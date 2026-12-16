package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

func serveLiveTestPlan(t *testing.T, ctx context.Context, plan *LivePlan, key [32]byte) (live.Endpoint, func()) {
	t.Helper()
	server, err := plan.Server(key, 1)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	life, cancel := context.WithCancel(ctx)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go server.ServeConn(life, conn)
		}
	}()
	endpoint, err := live.ParseEndpoint("tcp:" + listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return endpoint, func() { listener.Close(); cancel() }
}

func TestLiveCascadeBeforeReceiveAndAfterUpstreamStops(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	dir := t.TempDir()
	sink := snapshot.NewFileSink(dir, "A", nil, false, nil)
	defer sink.Close()
	lower, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(bytes.Repeat([]byte{0x5b}, 8192)), nil)
	if err != nil {
		t.Fatal(err)
	}
	runtime, _ := publishPortable(t, lower)
	logical, err := sandboxfile.BuildSource(publishSource(t, bytes.Repeat([]byte{0x6a}, 8192)), nil, runtime)
	if err != nil {
		t.Fatal(err)
	}
	_, path, err := sink.AbsorbSandbox(ctx, logical)
	if err != nil {
		t.Fatal(err)
	}
	pA, err := NewPublisher(storage, PublicationTarget{Kind: PublicationLive}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pA.Close()
	planA, err := pA.PlanLive(ctx, FrozenPublishSource{Reference: path}, RewriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer planA.Close()
	endpoint, stopA := serveLiveTestPlan(t, ctx, planA, key)
	defer stopA()
	dest := t.TempDir()
	owner, err := storage.NewLiveOwner(ctx, LiveOptions{Directory: dest, Owner: "B", Mode: "local", EnableCheckpoint: true, Inputs: []live.Input{{Endpoint: endpoint}}})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	unblock := blockLiveHolderWrites(t, owner, planA.References()...)
	defer unblock()
	defer cleanupLiveHolder(t, owner)
	access := storage.WithLiveOwner(owner)
	ref, err := manifest.ParseRef(planA.Result.Ref)
	if err != nil {
		t.Fatal(err)
	}
	stream, scope, err := access.OpenLive(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	root, err := sandboxfile.Open(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range portableDiskRefs(root.Portable) {
		child, err := manifest.ParseRef(item.raw)
		if err != nil {
			t.Fatal(err)
		}
		if child.Scheme == manifest.RefSchemeLive {
			s, _, err := scope.OpenLive(ctx, child)
			if err != nil {
				t.Fatal(err)
			}
			s.Close()
		}
	}
	retainedPortable, err := scope.ScopeLiveGraph(root.Portable)
	if err != nil {
		t.Fatal(err)
	}
	root.Close()
	// SDK storage views keep both remapped aliases and preceding owners when
	// publication creates an authenticated reference-rewrite view.
	binding, ok := owner.BindingID("")
	if !ok {
		t.Fatal("missing default Live binding")
	}
	aliased, err := access.WithLiveBindings(map[string]string{"upstream": binding})
	if err != nil {
		t.Fatal(err)
	}
	nextOwner, err := storage.NewLiveOwner(ctx, LiveOptions{Directory: t.TempDir(), Owner: "next", EnableCheckpoint: true})
	if err != nil {
		t.Fatal(err)
	}
	defer nextOwner.Close()
	for _, tc := range []struct {
		name, source string
		access       *ProcessStorage
	}{
		{"rewrite-alias", "upstream", aliased},
		{"rewrite-borrowed-owner", "b" + binding, access.WithLiveOwner(nextOwner)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			publisher, err := NewPublisher(tc.access, PublicationTarget{Kind: PublicationLive}, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer publisher.Close()
			routed := ref
			routed.Source = tc.source
			for _, options := range []RewriteOptions{{}, {ReduceAny: true, SkipVerify: true}} {
				plan, err := publisher.PlanLive(ctx, FrozenPublishSource{Reference: routed.String()}, options)
				if err != nil {
					t.Fatal(err)
				}
				if len(plan.References()) == 0 {
					t.Fatal("publication lost the Live graph")
				}
				if err := plan.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
	if err := owner.Seal(ctx, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	// Retention in a second checkpoint directory records private binding
	// provenance. A fresh storage view must find B's holder without A's address.
	retained := t.TempDir()
	directoryOwner, err := diffstore.LockDirectory(retained)
	if err != nil {
		t.Fatal(err)
	}
	if err := access.RetainLiveAccess(directoryOwner); err != nil {
		t.Fatal(err)
	}
	directoryOwner.Close()
	t.Run("compacted-disk-retained-source", func(t *testing.T) {
		f := newDiffCheckpointFixture(t)
		requireDiskIO(t, access.RetainLiveAccess(f.owner))
		f.cfg.Version = 2
		d := &f.cfg.Boot.Disks[0]
		d.PureBlock = true
		target := snapshot.NewFileSink(f.dir, "depth", nil, false, nil)
		defer target.Close()
		refs := make([]string, config.MaxPortableLayerRefs+1)
		for i := range refs[:len(refs)-1] {
			refs[i], _, err = target.AbsorbOverlay(ctx, bytes.NewReader(bytes.Repeat([]byte{byte(i)}, 4096)), nil)
			requireDiskIO(t, err)
		}
		refs[len(refs)-1] = retainedPortable.Boot.Root.BaseFromRefs[0]
		d.Base, d.BaseFromRefs = refs[0], refs[1:]
		const id = "live-deep"
		w, err := diffstore.Create(filepath.Join(f.dir, "diffs", id+".diff"), diffstore.Options{
			DiffID: id, BaseID: DiffCheckpointBaseID(d.PortableRootConfig), LogicalSize: 8192,
		})
		requireDiskIO(t, err)
		requireDiskIO(t, w.Checkpoint(ctx, f.cp.CheckpointID))
		requireDiskIO(t, w.Close())
		f.cp.Generation = sandboxfile.NewFrozenGeneration()
		f.cp.Disks[0].DiffID = id
		saved, err := sandboxfile.BuildCheckpointSource(ctx, f.cfg, f.cp)
		requireDiskIO(t, err)
		_, file, err := target.AbsorbSandbox(ctx, saved)
		requireDiskIO(t, err)
		p, err := NewPublisher(storage, PublicationTarget{Kind: PublicationLive}, nil, nil)
		requireDiskIO(t, err)
		defer p.Close()
		plan, err := p.PlanCheckpointLive(ctx, FrozenPublishSource{Reference: file, DiskName: d.Name}, "B", f.cp.CheckpointID)
		requireDiskIO(t, err)
		defer plan.Close()
		var inherited [1]byte
		_, err = plan.owner.objects[plan.Disk.Base].source.ReadAt(ctx, inherited[:], 4096)
		requireDiskIO(t, err)
		if inherited[0] != 0x5b || len(plan.References()) != 1 {
			t.Fatal("compaction lost the retained Live parent")
		}
	})
	t.Run("selected-disk-retained-source", func(t *testing.T) {
		publisher, err := NewPublisher(storage, PublicationTarget{Kind: PublicationLive}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer publisher.Close()
		size := int64(8192)
		disk := DiskV1{Kind: "disk", Version: 1, Size: &size, Base: retainedPortable.Boot.Root.BaseFromRefs[0]}
		plan, err := publisher.PlanLive(ctx, FrozenPublishSource{Disk: &disk, Directory: retained}, RewriteOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if plan.Disk == nil || *plan.Disk.Size != size || len(plan.References()) != 1 {
			t.Fatal("selected disk lost its retained layer")
		}
		if err := plan.Close(); err != nil {
			t.Fatal(err)
		}
	})
	for _, mode := range []string{"local", "bundle", "store"} {
		t.Run("selected-disk-retained-"+mode, func(t *testing.T) {
			size := int64(8192)
			parent := retainedPortable.Boot.Root.BaseFromRefs[0]
			// Two readers of the retained layer must both close before its owner.
			disk := DiskV1{Kind: "disk", Version: 1, Size: &size, Base: parent, BaseFromRefs: []string{parent}}
			directory := t.TempDir()
			target := PublicationTarget{Kind: PublicationDirectory, Directory: directory}
			locations := config.RefLocations{}
			publishStorage := storage
			outputMode := mode
			if mode == "bundle" {
				target.Location = "output"
				locations[target.Location] = directory
			}
			if mode == "store" {
				storeConfig, _ := manifestPublisherFixture(t)
				storeConfig.Manifest.Key = cfg.Manifest.Key
				publishStorage, err = NewProcessStorageWithCustomerKey(storeConfig, func() ([32]byte, error) { return key, nil })
				if err != nil {
					t.Fatal(err)
				}
				defer publishStorage.Close()
				target = PublicationTarget{Kind: PublicationStore}
				outputMode = ""
			}
			result, err := publishStorage.PublishDisk(ctx, PublishDiskRequest{Mode: outputMode,
				Source: FrozenPublishSource{Disk: &disk, Directory: retained}, Target: target})
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(result.Disk.Base, "live://") || !bytes.Equal(readExportedDisk(t, publishStorage, result.Disk, directory, locations), bytes.Repeat([]byte{0x5b}, int(size))) {
				t.Fatal("ordinary publication did not materialize the retained Live layer")
			}
		})
	}
	t.Run("selected-disk-retained-error-cleanup", func(t *testing.T) {
		size := int64(4096) // The retained 8192-byte layer disagrees with this bound size.
		disk := DiskV1{Kind: "disk", Version: 1, Size: &size, Base: retainedPortable.Boot.Root.BaseFromRefs[0]}
		_, err := storage.PublishDisk(ctx, PublishDiskRequest{Source: FrozenPublishSource{Disk: &disk, Directory: retained},
			Target: PublicationTarget{Kind: PublicationDirectory, Directory: t.TempDir()}})
		if err == nil || !strings.Contains(err.Error(), "capacity does not match") {
			t.Fatalf("expected capacity failure after borrowing the Live layer, got %v", err)
		}
	})
	privateRoot, err := scope.ScopeLiveRef(ref.String())
	if err != nil {
		t.Fatal(err)
	}
	borrowed, closeAccess, err := storage.OpenCheckpointLiveAccess(ctx, retained)
	if err != nil {
		t.Fatal(err)
	}
	if closeAccess == nil {
		t.Fatal("missing imported binding access")
	}
	pB, err := NewPublisher(borrowed, PublicationTarget{Kind: PublicationLive}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	planB, err := pB.PlanLive(ctx, FrozenPublishSource{Reference: privateRoot}, RewriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	report, _ := json.Marshal(planB.Report)
	if bytes.Contains(report, []byte("@source:")) {
		t.Fatalf("receiver alias leaked in report: %s", report)
	}
	for _, raw := range planB.References() {
		r, err := manifest.ParseRef(raw)
		if err != nil {
			t.Fatal(err)
		}
		_, err = manifest.ParseLiveObjectID(r.Path)
		if err != nil {
			t.Fatal(err)
		}
		if planB.owner.objects[raw].source.(*liveFrozenSource).identity.SandboxID != "B" || r.Source != "" {
			t.Fatalf("C received non-B identity: %s", raw)
		}
	}
	endpointB, stopB := serveLiveTestPlan(t, ctx, planB, key)
	conn, err := net.Dial(endpointB.Network, endpointB.Address)
	if err != nil {
		t.Fatal(err)
	}
	client, err := live.NewSession(ctx, conn, key, nil)
	if err != nil {
		t.Fatal(err)
	}
	var layer string
	for _, raw := range planB.References() {
		if planB.owner.objects[raw].metadata.Role == "overlay" {
			layer = raw
		}
	}
	if layer == "" {
		t.Fatal("missing cascade disk layer")
	}
	fromB, err := client.Open(ctx, layer, false)
	if err != nil {
		t.Fatal(err)
	}
	var got [32]byte
	if _, err := fromB.ReadAt(ctx, got[:], 100); err != nil || got[0] != 0x5b {
		t.Fatalf("pending cascade: %x %v", got, err)
	}
	if ready, err := storage.LiveCheckpointStatus(ctx, dest, "B", planA.References()); err != nil || ready.Localized || ready.NeedsSource {
		t.Fatalf("receiving: %+v %v", ready, err)
	}
	unblock()
	if err := owner.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	stopA()
	t.Run("ordinary-offline-frozen-root", func(t *testing.T) {
		dir := t.TempDir()
		p, err := NewPublisher(storage, PublicationTarget{Kind: PublicationDirectory, Directory: dir}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		result, err := p.PublishFrozen(ctx, FrozenPublishSource{Reference: ref.String(), Directory: dest}, RewriteOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if result.Role != RoleSandbox || strings.Contains(result.Ref, "live://") {
			t.Fatal(result.Ref)
		}
		for _, raw := range result.SandboxRefs {
			if strings.HasPrefix(raw, "live://") {
				t.Fatal("unmaterialized parent", raw)
			}
		}
	})
	if ready, err := storage.LiveCheckpointStatus(ctx, dest, "B", planA.References()); err != nil || !ready.Localized || ready.NeedsSource {
		t.Fatalf("localized: %+v %v", ready, err)
	}
	if ready, err := storage.LiveCheckpointStatus(ctx, dest, "other", planA.References()); err == nil || ready.Localized {
		t.Fatalf("wrong owner: %+v %v", ready, err)
	}
	if _, err := fromB.ReadAt(ctx, got[:], 4096); err != nil || got[0] != 0x5b {
		t.Fatalf("cascade changed after B completion: %x %v", got, err)
	}
	fromB.Close()
	client.Close()
	stopB()
	planB.Close()
	pB.Close()
	closeAccess.Close()
	// A local checkpoint discovers and owns its imported Live access inside
	// PlanLive. Closing that plan must release its readers before their owner.
	retainedConfig, err := config.MarshalPortableSandboxConfig(retainedPortable)
	if err != nil {
		t.Fatal(err)
	}
	retainedSource, err := sandboxfile.BuildSource(publishSource(t, bytes.Repeat([]byte{0x7c}, 8192)), nil, retainedConfig)
	if err != nil {
		t.Fatal(err)
	}
	retainedSink := snapshot.NewFileSink(retained, "B", nil, false, nil)
	defer retainedSink.Close()
	_, retainedPath, err := retainedSink.AbsorbSandbox(ctx, retainedSource)
	if err != nil {
		t.Fatal(err)
	}
	filePublisher, err := NewPublisher(storage, PublicationTarget{Kind: PublicationLive}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer filePublisher.Close()
	for _, options := range []RewriteOptions{{}, {ReduceAny: true, SkipVerify: true}} {
		filePlan, err := filePublisher.PlanLive(ctx, FrozenPublishSource{Reference: retainedPath}, options)
		if err != nil {
			t.Fatal(err)
		}
		closed := make(chan error, 1)
		go func() { closed <- filePlan.Close() }()
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("local checkpoint Live plan kept reader borrows while closing their owner")
		}
	}
	// The same retained input can now be published as ordinary local files.
	localAccess, closeLocal, err := storage.OpenCheckpointLiveAccess(ctx, retained)
	if err != nil {
		t.Fatal(err)
	}
	defer closeLocal.Close()
	localPublisher, err := NewDirectoryPublisher(localAccess, t.TempDir(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer localPublisher.Close()
	result, err := localPublisher.Publish(ctx, privateRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range result.SandboxRefs {
		if strings.HasPrefix(raw, "live://") {
			t.Fatalf("ordinary publication retained Live dependency: %s", raw)
		}
	}
}
