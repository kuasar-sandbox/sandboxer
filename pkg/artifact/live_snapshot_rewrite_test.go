package artifact

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

func TestLiveSnapshotRewriteLoadsRetainedMemoryBindings(t *testing.T) {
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
	portable, _ := publishPortable(t, lower)
	eSource, err := sandboxfile.BuildSource(publishSource(t, bytes.Repeat([]byte{0x6a}, 8192)), nil, portable)
	if err != nil {
		t.Fatal(err)
	}
	e, _, err := sink.AbsorbSandbox(ctx, eSource)
	if err != nil {
		t.Fatal(err)
	}
	writeSnapshot := func(target *snapshot.FileSink, parents []string) string {
		t.Helper()
		tail, err := snapshot.MarshalConfig(&snapshot.Config{Version: snapshot.SnapshotConfigVersion, SandboxRef: e, FromRefs: parents})
		if err != nil {
			t.Fatal(err)
		}
		source, err := snapshotfile.BuildSource(publishSource(t, bytes.Repeat([]byte{0x7c}, 8192)), []byte("{}"), []byte("{}"), tail)
		if err != nil {
			t.Fatal(err)
		}
		_, path, err := target.AbsorbSnapshot(ctx, source)
		if err != nil {
			t.Fatal(err)
		}
		return path
	}
	parent := writeSnapshot(sink, nil)
	publisher, err := NewPublisher(storage, PublicationTarget{Kind: PublicationLive}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer publisher.Close()
	parentPlan, err := publisher.PlanLive(ctx, FrozenPublishSource{Reference: parent}, RewriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer parentPlan.Close()
	endpoint, stop := serveLiveTestPlan(t, ctx, parentPlan, key)
	defer stop()
	owner, err := storage.NewLiveOwner(ctx, LiveOptions{Directory: t.TempDir(), Owner: "B", EnableCheckpoint: true, Inputs: []live.Input{{Endpoint: endpoint}}})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	unblock := blockLiveHolderWrites(t, owner, parentPlan.References()...)
	defer unblock()
	defer cleanupLiveHolder(t, owner)
	access := storage.WithLiveOwner(owner)
	ref, _ := manifest.ParseRef(parentPlan.Result.Ref)
	stream, scope, err := access.OpenLive(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	stream.Close()
	privateParent, err := scope.ScopeLiveRef(ref.String())
	if err != nil {
		t.Fatal(err)
	}
	if err := owner.Seal(ctx, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	retained := t.TempDir()
	lock, err := diffstore.LockDirectory(retained)
	if err != nil {
		t.Fatal(err)
	}
	if err := access.RetainLiveAccess(lock); err != nil {
		lock.Close()
		t.Fatal(err)
	}
	lock.Close()
	retainedSink := snapshot.NewFileSink(retained, "B", nil, false, nil)
	defer retainedSink.Close()
	if _, _, err := retainedSink.AbsorbOverlay(ctx, bytes.NewReader(bytes.Repeat([]byte{0x5b}, 8192)), nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := retainedSink.AbsorbSandbox(ctx, eSource); err != nil {
		t.Fatal(err)
	}
	input := writeSnapshot(retainedSink, []string{privateParent})
	for _, options := range []RewriteOptions{{}, {ReduceAny: true, SkipVerify: true}} {
		plan, err := publisher.PlanLive(ctx, FrozenPublishSource{Reference: input}, options)
		if err != nil {
			t.Fatalf("rewrite=%t: %v", options.ReduceAny, err)
		}
		closed := make(chan error, 1)
		go func() { closed <- plan.Close() }()
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("Snapshot plan closed a retained owner before its readers")
		}
	}
}
