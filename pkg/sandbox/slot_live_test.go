package sandbox

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/vhost"
)

type liveSlotBytes struct{}

func (liveSlotBytes) Size() uint64 { return 8192 }
func (s liveSlotBytes) RunAt(off, limit uint64) (sparse.Run, error) {
	if off >= s.Size() {
		return nil, io.EOF
	}
	return liveSlotRun{s, off, off + min(limit, s.Size()-off)}, nil
}
func (liveSlotBytes) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	for i := range b {
		b[i] = byte(off + uint64(i))
	}
	return len(b), nil
}

type liveSlotRun struct {
	s        liveSlotBytes
	off, end uint64
}

func (r liveSlotRun) Offset() uint64       { return r.off }
func (r liveSlotRun) End() uint64          { return r.end }
func (r liveSlotRun) Kind() sparse.RunKind { return sparse.Data }
func (r liveSlotRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	return r.s.ReadAt(ctx, b, r.off+off)
}

func newLiveSlotRuntime(t *testing.T, ctx context.Context, count int) *Runtime {
	t.Helper()
	return newLiveSlotRuntimeWithConfig(t, ctx, count, nil)
}

func newLiveSlotRuntimeWithConfig(t *testing.T, ctx context.Context, count int, manifestCfg *config.ManifestConfig) *Runtime {
	t.Helper()
	dir := t.TempDir()
	runRoot, err := os.MkdirTemp("", "slot-holder-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(runRoot) })
	storage, err := artifact.NewProcessStorageWithCustomerKey(manifestCfg, func() ([32]byte, error) { return [32]byte{0x81}, nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { storage.Close() })
	owner, err := diffstore.LockDirectory(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { owner.Close() })
	cache, err := diffstore.NewCache(64<<10, 32<<10)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cache.Close() })
	cfg := &config.SandboxConfig{}
	portable := testRunFromPortable(t)
	portable.Version = 2
	portable.Boot.Disks = nil
	var specs []vhost.BlockDeviceSpec
	for i := range count {
		name := string(rune('A' + i))
		slot := &config.DiskSlotConfig{}
		cfg.Boot.Disks = append(cfg.Boot.Disks, config.DiskConfig{Name: name, Slot: slot})
		portable.Boot.Disks = append(portable.Boot.Disks, config.PortableDiskConfig{Name: name, Slot: slot})
		portable.Mounts = append(portable.Mounts, config.MountConfig{Type: "disk", Source: name, Target: "/" + name})
		specs = append(specs, vhost.BlockDeviceSpec{Slot: true})
	}
	set, err := vhost.NewBackendSet(specs)
	if err != nil {
		t.Fatal(err)
	}
	if err = set.Bind(make([]vhost.Backend, count)); err != nil {
		t.Fatal(err)
	}
	h := &SnapshotHandler{Cfg: cfg, PortableConfig: portable, Disks: make([]SnapDiskRef, count+1), Storage: storage}
	r := &Runtime{state: runtimeRunning, lifeCtx: ctx, sandboxID: "receiver", baseDir: filepath.Dir(dir), diskStorage: storage, diskCache: cache, diskBackends: set, diskSnapshot: h, checkpointOwner: owner,
		spec: RuntimeSpec{HolderExecutable: testHolderBinary, EnableCheckpoint: true, RunID: ctl.NewBindAttemptID(), RuntimeRoot: runRoot, checkpointPlan: &CheckpointDiskPlan{Directory: dir, Disks: make([]CheckpointDiskBinding, count+1)}}}
	for i := range count {
		h.Servers = append(h.Servers, vhost.NewServer("", set.DeviceBackends()[i], func(string, ...any) {}))
		h.Disks[i+1] = SnapDiskRef{Slot: true}
		r.diskInventory = append(r.diskInventory, diskEntry{DiskState: ctl.DiskState{Name: string(rune('A' + i)), Ordinal: i, State: diskUnbound}, deviceIndex: i, reserved: true, dynamic: true})
	}
	t.Cleanup(func() {
		r.closeBoundDisks()
		for _, o := range r.liveBindOwners {
			o.Close()
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for {
			err := storage.CleanupHolderTasks(cleanupCtx, artifact.Checkpoint{Directory: dir, SandboxID: r.sandboxID, Retain: []artifact.CheckpointSource{}})
			if errors.Is(err, artifact.ErrCheckpointMemoryReadersBusy) && cleanupCtx.Err() == nil {
				time.Sleep(time.Millisecond)
				continue
			}
			if err != nil {
				t.Error("holder cleanup:", err)
			}
			break
		}
		for _, o := range r.liveBindOwners {
			if err := o.Wait(cleanupCtx); err != nil {
				t.Log("holder ended:", err)
			}
		}
	})
	return r
}

func serveSlowLiveSlot(t *testing.T, ctx context.Context, stops ...*func()) (string, string, <-chan struct{}, func()) {
	t.Helper()
	return serveLiveSlotSource(t, ctx, liveSlotBytes{}, stops...)
}

func serveLiveSlotSource(t *testing.T, ctx context.Context, source sparse.Source, stops ...*func()) (string, string, <-chan struct{}, func()) {
	t.Helper()
	ref, err := manifest.NewLiveRef(manifest.LiveLocator{SandboxID: "publisher", CheckpointID: "frozen", ArtifactID: "overlay/g1"})
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}, 8), make(chan struct{})
	server, err := live.NewServer([32]byte{0x81}, map[string]live.OpenArtifact{ref.String(): func(ctx context.Context) (*live.Artifact, error) {
		entered <- struct{}{}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
		}
		return &live.Artifact{Metadata: live.Metadata{Ref: ref.String(), Role: "overlay", Entry: "overlay", Size: 8192, PayloadSize: 8192}, Source: source, Close: func() error { return nil }}, nil
	}}, 4)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	life, cancel := context.WithCancel(ctx)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go server.ServeConn(life, c)
		}
	}()
	once := sync.OnceFunc(func() { close(release) })
	for _, stop := range stops {
		*stop = func() { cancel(); l.Close() }
	}
	t.Cleanup(func() { once(); cancel(); l.Close() })
	return "tcp:" + l.Addr().String(), ref.String(), entered, once
}

func TestRestoredLiveSlotUsesExplicitHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	r := newLiveSlotRuntimeWithConfig(t, ctx, 3, runFromManifestConfig([32]byte{0x81}, ""))
	params := VMParams{EnableCheckpoint: true, CheckpointMode: ctl.SnapshotModeBundle,
		HolderExecutable: testHolderBinary, DiskPlan: r.spec.checkpointPlan}
	r.spec.HolderExecutable = ""
	r.spec.restoreDisks(&params, nil)
	t.Setenv("PATH", t.TempDir())
	checkLiveSlotReuse(t, ctx, r, true)
}

func TestLiveSlotReusesKnownBindingAfterPublisherStops(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	checkLiveSlotReuse(t, ctx, newLiveSlotRuntime(t, ctx, 3), false)
}

func checkLiveSlotReuse(t *testing.T, ctx context.Context, r *Runtime, wantBundle bool) {
	t.Helper()
	var stop func()
	endpoint, ref, _, release := serveSlowLiveSlot(t, ctx, &stop)
	release()
	req := BindDiskRequest{SlotName: "A", Disk: config.DiskV1{Kind: "disk", Version: 1, Base: ref}, LiveFrom: []ctl.LiveBindSource{{Endpoint: endpoint}}, AttemptID: ctl.NewBindAttemptID()}
	if err := r.BindDisk(ctx, req); err != nil {
		t.Fatal(err)
	}
	owner := r.liveBindOwners[0]
	if err := owner.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	store, err := holder.NewStore(filepath.Join(r.checkpointDirectoryOwner().Directory, ".live", "binds", req.AttemptID))
	if err != nil {
		t.Fatal(err)
	}
	records, err := store.Records()
	if err != nil || len(records) != 1 || !records[0].Complete || strings.Contains(records[0].LocalRef, "@manifest:") != wantBundle {
		t.Fatalf("expected completed binding with bundle=%t, got %+v, %v", wantBundle, records, err)
	}
	id, ok := owner.BindingID("")
	if !ok {
		t.Fatal("missing authenticated binding")
	}
	stop()
	req.SlotName, req.AttemptID = "B", ctl.NewBindAttemptID()
	req.Disk.Base = ref + "@source:known"
	req.LiveFrom = []ctl.LiveBindSource{{Source: "known", BindingID: id, Endpoint: "tcp:127.0.0.1:1"}}
	if err := r.BindDisk(ctx, req); err != nil {
		t.Fatalf("offline known binding: %v", err)
	}
	if len(r.liveBindOwners) != 1 || len(r.diskOwned) != 2 {
		t.Fatalf("owners=%d writers=%d", len(r.liveBindOwners), len(r.diskOwned))
	}
	var b [1]byte
	if _, err := r.diskBackends.DeviceBackends()[1].ReadAt(b[:], 4097); err != nil || b[0] != 1 {
		t.Fatalf("cold read: %x %v", b, err)
	}
	req.AttemptID = ctl.NewBindAttemptID()
	if err := r.BindDisk(ctx, req); err != nil {
		t.Fatalf("retry reused binding: %v", err)
	}
	req.SlotName, req.AttemptID = "C", ctl.NewBindAttemptID()
	req.LiveFrom[0].BindingID = "untrusted"
	if err := r.BindDisk(ctx, req); !errors.Is(err, ctl.ErrDiskConflict) {
		t.Fatalf("unknown identity: %v", err)
	}
	if len(r.diskOwned) != 2 {
		t.Fatal("unknown binding installed writer")
	}
}

func TestLiveSlotPreparationLeavesCaptureAvailableAndMergesConcurrentSlots(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	r := newLiveSlotRuntime(t, ctx, 2)
	endpoint, ref, entered, release := serveSlowLiveSlot(t, ctx)
	requests := make([]BindDiskRequest, 2)
	results := make(chan error, 2)
	for i := range requests {
		requests[i] = BindDiskRequest{SlotName: string(rune('A' + i)), Disk: config.DiskV1{Kind: "disk", Version: 1, Base: ref}, LiveFrom: []ctl.LiveBindSource{{Endpoint: endpoint}}, AttemptID: ctl.NewBindAttemptID(), ExpectedRunID: r.RunID()}
		go func(i int) { results <- r.BindDisk(ctx, requests[i]) }(i)
		select {
		case <-entered:
		case err := <-results:
			t.Fatalf("bind returned before blocked preparation: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	query := requests[0]
	query.ReconcileOnly = true
	if err := r.BindDisk(ctx, query); !errors.Is(err, ctl.ErrDiskPending) {
		t.Fatalf("pending: %v", err)
	}
	if err := r.diskSnapshot.capture.begin(); err != nil {
		t.Fatalf("network preparation holds capture: %v", err)
	}
	for _, d := range r.diskSnapshot.PortableConfig.Boot.Disks {
		if d.Binding != nil {
			t.Fatal("partial bind exposed")
		}
	}
	r.diskSnapshot.capture.finish(false)
	release()
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range r.diskSnapshot.PortableConfig.Boot.Disks {
		if d.Binding == nil {
			t.Fatalf("parallel commit lost %s", d.Name)
		}
	}
	if len(r.diskOwned) != 2 {
		t.Fatalf("writers=%d", len(r.diskOwned))
	}
	for _, req := range requests {
		if err := r.BindDisk(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	if len(r.diskOwned) != 2 {
		t.Fatal("ACK retry installed another writer")
	}
	if err := r.BindDisk(ctx, query); err != nil {
		t.Fatalf("committed: %v", err)
	}
	query.ExpectedRunID = "stale"
	if err := r.BindDisk(ctx, query); !errors.Is(err, ctl.ErrDiskConflict) {
		t.Fatalf("stale run: %v", err)
	}
	query = requests[0]
	query.AttemptID = ctl.NewBindAttemptID()
	query.ReconcileOnly = true
	if err := r.BindDisk(ctx, query); !errors.Is(err, ctl.ErrDiskNotFound) {
		t.Fatalf("missing: %v", err)
	}
	query.ReconcileOnly = false
	if err := r.BindDisk(ctx, query); !errors.Is(err, ctl.ErrDiskNotFound) {
		t.Fatalf("late original: %v", err)
	}
	bad := requests[0]
	bad.Disk.Base = ref + "@source:T"
	if err := r.BindDisk(ctx, bad); !errors.Is(err, ctl.ErrDiskConflict) {
		t.Fatalf("changed attempt: %v", err)
	}
	for i, backend := range r.diskBackends.DeviceBackends() {
		var b [1]byte
		if _, err := backend.ReadAt(b[:], 4097); err != nil || b[0] != 1 {
			t.Fatalf("slot %d cold read: %x %v", i, b, err)
		}
	}
	for _, owner := range r.liveBindOwners {
		if err := owner.Wait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	retry := requests[0]
	retry.AttemptID = ctl.NewBindAttemptID()
	if err := r.BindDisk(ctx, retry); err != nil {
		t.Fatalf("same binding with new attempt: %v", err)
	}
	if len(r.diskOwned) != 2 || len(r.liveBindOwners) != 2 {
		t.Fatal("new attempt created another writer or receive owner")
	}
	retry.AttemptID = ctl.NewBindAttemptID()
	retry.LiveFrom = []ctl.LiveBindSource{{Endpoint: endpoint, BindingID: "different-owner"}}
	if err := r.BindDisk(ctx, retry); !errors.Is(err, ctl.ErrDiskConflict) {
		t.Fatalf("binding substitution: %v", err)
	}
}

func TestLiveSlotCancellationAndRetirementDoNotPublishCandidate(t *testing.T) {
	for _, terminal := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancel", true: "retire"}[terminal], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			r := newLiveSlotRuntime(t, ctx, 1)
			endpoint, ref, entered, release := serveSlowLiveSlot(t, ctx)
			request := BindDiskRequest{SlotName: "A", Disk: config.DiskV1{Kind: "disk", Version: 1, Base: ref}, LiveFrom: []ctl.LiveBindSource{{Endpoint: endpoint}}, AttemptID: ctl.NewBindAttemptID()}
			attempt, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan error, 1)
			go func() { done <- r.BindDisk(attempt, request) }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if terminal {
				if err := r.diskSnapshot.capture.begin(); err != nil {
					t.Fatal(err)
				}
				r.diskSnapshot.capture.finish(true)
				release()
			} else {
				stop()
			}
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("failed preparation committed")
				}
			case <-ctx.Done():
				t.Fatal("cancellation cleanup blocked")
			}
			if len(r.diskOwned) != 0 || r.diskSnapshot.PortableConfig.Boot.Disks[0].Binding != nil {
				t.Fatal("candidate became visible")
			}
		})
	}
}

func TestRetainAuthenticatedLiveDiskGraph(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	r := newLiveSlotRuntime(t, ctx, 1)
	endpoint, ref, _, release := serveSlowLiveSlot(t, ctx)
	release()
	if err := r.BindDisk(ctx, BindDiskRequest{
		SlotName: "A", AttemptID: ctl.NewBindAttemptID(),
		Disk:     config.DiskV1{Kind: "disk", Version: 1, Base: ref + "@source:input"},
		LiveFrom: []ctl.LiveBindSource{{Source: "input", Endpoint: endpoint}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.liveBindOwners[0].Wait(ctx); err != nil {
		t.Fatal(err)
	}
	id, ok := r.liveBindOwners[0].BindingID("input")
	if !ok {
		t.Fatal("authenticated binding is missing")
	}
	// A launch-local alias can disappear after admission. A retained
	// current disk must stay valid with just the private, durable scope.
	c0, err := r.diskSnapshot.PortableConfig.Clone()
	if err != nil {
		t.Fatal(err)
	}
	c0.Boot.Root = config.PortableRootConfig{Base: "self"}
	cfg := r.diskSnapshot.Cfg
	run := &artifact.CurrentRun{SandboxID: "receiver", InstanceID: "test", RunID: "run"}
	// Reuse the plan published by BindDisk. Re-planning a live writer
	// would constitute a second attempt to take over its DIFF.
	plan := r.spec.checkpointPlan
	recorded := false
	record := func(_ context.Context, _ *diffstore.DirectoryOwner, _ artifact.CurrentRun, saved *config.PortableSandboxConfig, disks []artifact.CurrentDisk, _ config.RefLocations) error {
		recorded = true
		graph := saved.Boot.Disks[0].PortableRootConfig
		if graph.Base != ref+"@source:b"+id || disks[1].BaseID != artifact.DiffCheckpointBaseID(graph) {
			t.Fatal("retained disk no longer matches its private binding")
		}
		return nil
	}
	if err := retainCurrentDiskPlan(ctx, r.diskStorage, record, r.checkpointOwner, run, cfg, c0, "", plan, []int64{8192, 8192}, nil); err != nil || !recorded {
		t.Fatalf("retention recorded=%v: %v", recorded, err)
	}
}

// Keep all payload reads pending until the negative reconciliation. Opening
// metadata is enough to discover a mismatch when no size was declared.
type heldSlotPayload struct {
	liveSlotBytes
	release <-chan struct{}
}

func (s heldSlotPayload) RunAt(off, limit uint64) (sparse.Run, error) {
	run, err := s.liveSlotBytes.RunAt(off, limit)
	if err != nil {
		return nil, err
	}
	return heldSlotRun{run, s.release}, nil
}

type heldSlotRun struct {
	sparse.Run
	release <-chan struct{}
}

func (r heldSlotRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-r.release:
		return r.Run.ReadAt(ctx, b, off)
	}
}

func TestLiveSlotRejectsMismatchedCapacity(t *testing.T) {
	for _, tc := range []struct {
		name     string
		declared bool
	}{{"declared", true}, {"discovered", false}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			r := newLiveSlotRuntime(t, ctx, 1)
			fixed := int64(16384)
			r.diskInventory[0].dynamic = false
			r.diskInventory[0].SizeBytes = &fixed
			payload := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(payload) })
			defer unblock()
			endpoint, ref, entered, release := serveLiveSlotSource(t, ctx, heldSlotPayload{release: payload})
			release()
			req := BindDiskRequest{SlotName: "A", Disk: config.DiskV1{Kind: "disk", Version: 1, Base: ref}, LiveFrom: []ctl.LiveBindSource{{Endpoint: endpoint}}, AttemptID: ctl.NewBindAttemptID(), ExpectedRunID: r.RunID()}
			if tc.declared {
				size := int64(8192)
				req.Disk.Size = &size
			}
			if err := r.BindDisk(ctx, req); !errors.Is(err, ctl.ErrDiskCapacity) {
				t.Fatal("capacity", err)
			}
			req.ReconcileOnly = true
			if err := r.BindDisk(ctx, req); !errors.Is(err, ctl.ErrDiskNotFound) || r.diskInventory[0].State != diskUnbound {
				t.Fatal("not absent", err)
			}
			unblock()
			dir := filepath.Join(r.checkpointDirectoryOwner().Directory, ".live", "binds", req.AttemptID)
			if tc.declared {
				if _, err := os.Stat(dir); !os.IsNotExist(err) || len(entered) != 0 {
					t.Fatal("known mismatch opened publisher or receiver", err)
				}
				return
			}
			if len(entered) == 0 {
				t.Fatal("missing capacity probe")
			}
			// Opening a store at the old path would recreate the directory
			// and silently test an empty store.
			if _, err := os.Lstat(dir); !os.IsNotExist(err) {
				t.Fatal("private path not released", err)
			}
			retired, err := os.ReadDir(filepath.Dir(dir))
			if err != nil || len(retired) != 1 {
				t.Fatal("expected one retired receiver", err)
			}
			store, err := holder.NewStore(filepath.Join(filepath.Dir(dir), retired[0].Name()))
			if err != nil {
				t.Fatal(err)
			}
			records, err := store.Records()
			if err != nil || len(records) != 1 {
				t.Fatal("retired records", len(records), err)
			}
			for _, rec := range records {
				if !rec.Deleted {
					t.Fatal("private transfer still retained", rec.ID)
				}
			}
		})
	}
}

// Hold an opening guard beyond the caller's cleanup budget. Nothing else
// in this test runs checkpoint GC until after the assertions.
func TestLiveSlotRetirementOutlivesOpeningGuard(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 16*time.Second)
	defer cancel()
	r := newLiveSlotRuntime(t, ctx, 1)
	fixed := int64(16384)
	r.diskInventory[0].dynamic = false
	r.diskInventory[0].SizeBytes = &fixed
	payload := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(payload) })
	defer unblock()
	endpoint, ref, entered, release := serveLiveSlotSource(t, ctx, heldSlotPayload{release: payload})
	defer release()
	req := BindDiskRequest{SlotName: "A", Disk: config.DiskV1{Kind: "disk", Version: 1, Base: ref}, LiveFrom: []ctl.LiveBindSource{{Endpoint: endpoint}}, AttemptID: ctl.NewBindAttemptID(), ExpectedRunID: r.RunID()}
	result := make(chan error, 1)
	go func() { result <- r.BindDisk(ctx, req) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	store, err := holder.NewStore(filepath.Join(r.checkpointDirectoryOwner().Directory, ".live", "binds", req.AttemptID))
	if err != nil {
		t.Fatal(err)
	}
	guard, err := store.PinOpening()
	if err != nil {
		t.Fatal(err)
	}
	drop := sync.OnceFunc(func() {
		if err := guard.Close(); err != nil {
			t.Error(err)
		}
	})
	defer drop()
	release()
	select {
	case err := <-result:
		if !errors.Is(err, ctl.ErrDiskCapacity) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	probe := req
	probe.ReconcileOnly = true
	if err := r.BindDisk(ctx, probe); !errors.Is(err, ctl.ErrDiskNotFound) || r.diskInventory[0].State != diskUnbound {
		t.Fatal("reconcile", err)
	}
	if err := r.BindDisk(ctx, req); !errors.Is(err, ctl.ErrDiskNotFound) {
		t.Fatal("replay opened a retiring receiver", err)
	}
	drop()
	unblock()
	for {
		records, err := store.Records()
		if err != nil || len(records) != 1 {
			t.Fatal("records", len(records), err)
		}
		if records[0].Deleted {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("receiver still active after guard release")
		case <-time.After(20 * time.Millisecond):
		}
	}
	r.opsWG.Wait()
}

func TestLiveSlotRetryAfterCancellation(t *testing.T) {
	for _, reconcile := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "after-absence"}[reconcile], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 16*time.Second)
			defer cancel()
			r := newLiveSlotRuntime(t, ctx, 1)
			endpoint, ref, entered, release := serveSlowLiveSlot(t, ctx)
			req := BindDiskRequest{SlotName: "A", Disk: config.DiskV1{Kind: "disk", Version: 1, Base: ref}, LiveFrom: []ctl.LiveBindSource{{Endpoint: endpoint}}, AttemptID: ctl.NewBindAttemptID(), ExpectedRunID: r.RunID()}
			dir := filepath.Join(r.checkpointDirectoryOwner().Directory, ".live", "binds", req.AttemptID)
			op, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan error, 1)
			go func() { done <- r.BindDisk(op, req) }()
			select {
			case <-entered:
			case err := <-done:
				t.Fatal("did not open source", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			store, err := holder.NewStore(dir)
			if err != nil {
				t.Fatal(err)
			}
			generation, _, err := store.Bindings()
			if err != nil || generation == "" {
				t.Fatal("missing private binding", err)
			}
			guard, err := store.PinOpening()
			if err != nil {
				t.Fatal(err)
			}
			drop := sync.OnceFunc(func() {
				if err := guard.Close(); err != nil {
					t.Error(err)
				}
			})
			defer drop()
			stop()
			select {
			case err := <-done:
				t.Fatal("retired before the opening guard was released", err)
			case <-time.After(250 * time.Millisecond):
			}
			drop()
			if err := <-done; err == nil || len(r.diskOwned) != 0 {
				t.Fatal("cancel", err)
			}
			release()
			if reconcile {
				probe := req
				probe.ReconcileOnly = true
				if err := r.BindDisk(ctx, probe); !errors.Is(err, ctl.ErrDiskNotFound) {
					t.Fatal("reconcile", err)
				}
				if err := r.BindDisk(ctx, req); !errors.Is(err, ctl.ErrDiskNotFound) || len(r.diskOwned) != 0 {
					t.Fatal("late replay", err)
				}
				req.AttemptID = ctl.NewBindAttemptID()
			}
			if err := r.BindDisk(ctx, req); err != nil {
				t.Fatal("retry", err)
			}
			if !reconcile {
				if next, _, err := store.Bindings(); err != nil || next == "" || next == generation {
					t.Fatal("retry needs a fresh receiver at the same path", err)
				}
			}
			req.ReconcileOnly = true
			if err := r.BindDisk(ctx, req); err != nil || len(r.diskOwned) != 1 || len(r.liveBindOwners) != 1 {
				t.Fatal("committed retry", err)
			}
		})
	}
}

func TestLiveSlotInstalledCapacity(t *testing.T) {
	for _, fixed := range []bool{false, true} {
		t.Run(map[bool]string{false: "dynamic", true: "fixed"}[fixed], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			r := newLiveSlotRuntime(t, ctx, 1)
			size, wrong := int64(8192), int64(16384)
			if fixed {
				r.diskInventory[0].dynamic = false
				r.diskInventory[0].SizeBytes = &size
			}
			endpoint, ref, _, release := serveSlowLiveSlot(t, ctx)
			release()
			req := BindDiskRequest{SlotName: "A", Disk: config.DiskV1{Kind: "disk", Version: 1, Base: ref}, LiveFrom: []ctl.LiveBindSource{{Endpoint: endpoint}}, AttemptID: ctl.NewBindAttemptID(), ExpectedRunID: r.RunID()}
			if err := r.BindDisk(ctx, req); err != nil {
				t.Fatal(err)
			}
			if err := r.liveBindOwners[0].Wait(ctx); err != nil {
				t.Fatal(err)
			}
			writer := r.diskOwned[0].cow
			req.Disk.Size = &wrong
			if err := r.BindDisk(ctx, req); !errors.Is(err, ctl.ErrDiskConflict) {
				t.Fatal("changed original intent", err)
			}
			req.AttemptID = ctl.NewBindAttemptID()
			if err := r.BindDisk(ctx, req); !errors.Is(err, ctl.ErrDiskCapacity) {
				t.Errorf("wrong installed capacity: %v", err)
			}
			req.ReconcileOnly = true
			if err := r.BindDisk(ctx, req); !errors.Is(err, ctl.ErrDiskNotFound) {
				t.Errorf("rejected attempt reconciled: %v", err)
			}
			req.ReconcileOnly = false
			for _, assertion := range []*int64{&size, nil} {
				req.AttemptID, req.Disk.Size = ctl.NewBindAttemptID(), assertion
				if err := r.BindDisk(ctx, req); err != nil {
					t.Fatal("valid retry", err)
				}
			}
			if len(r.diskOwned) != 1 || r.diskOwned[0].cow != writer || *r.diskInventory[0].SizeBytes != size {
				t.Fatal("installed disk changed")
			}
		})
	}
}
