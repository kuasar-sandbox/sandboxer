package artifact

import (
	"bytes"
	"context"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
)

type countedLivePayload struct {
	data  *bytes.Reader
	reads atomic.Int64
}

func (s *countedLivePayload) ReadAt(b []byte, off int64) (int, error) {
	s.reads.Add(1)
	return s.data.ReadAt(b, off)
}

func budgetLiveFixture(t *testing.T, budget uint64) (*ProcessStorage, *LiveOwner, manifest.Ref, *countedLivePayload) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	key := [32]byte{0x46}
	storage, err := NewProcessStorageWithCustomerKey(nil, func() ([32]byte, error) { return key, nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { storage.Close() })
	ref, _ := manifest.NewLiveRef(manifest.LiveLocator{SandboxID: "A", CheckpointID: "frozen", ArtifactID: "overlay/generation"})
	payload := &countedLivePayload{data: bytes.NewReader(bytes.Repeat([]byte{0x67}, 1<<20))}
	source, _ := sparse.NewSource(payload, 1<<20, nil)
	server, err := live.NewServer(key, map[string]live.OpenArtifact{ref.String(): func(context.Context) (*live.Artifact, error) {
		return &live.Artifact{Metadata: live.Metadata{Ref: ref.String(), Role: "overlay", Entry: "overlay", Size: source.Size(), PayloadSize: source.Size()}, Source: source, Close: func() error { return nil }}, nil
	}}, 2)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go server.ServeConn(ctx, conn)
		}
	}()
	endpoint, _ := live.ParseEndpoint("tcp:" + listener.Addr().String())
	owner, err := storage.NewLiveOwner(ctx, LiveOptions{Directory: t.TempDir(), Owner: "B", EnableCheckpoint: true, Inputs: []live.Input{{Endpoint: endpoint}}, ReceiveConcurrency: 1, DiskBytes: budget})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { owner.Close() })
	return storage, owner, ref, payload
}

func TestLiveDiskBudgetFailurePreservesForegroundAndBoundsRetries(t *testing.T) {
	_, owner, ref, payload := budgetLiveFixture(t, 1)
	stream, _, err := owner.Open(t.Context(), ref, "")
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if err := owner.Seal(t.Context(), t.TempDir()); err != nil {
		t.Fatal(err)
	}
	if err := owner.Wait(t.Context()); err == nil || !strings.Contains(err.Error(), "no space left") {
		t.Fatalf("space failure: %v", err)
	}
	status := owner.Status()
	if len(status) != 1 || status[0].Attempts != 3 || status[0].Phase != "failed" || status[0].Bytes != 0 {
		t.Fatalf("bounded failure status: %+v", status)
	}
	if payload.reads.Load() != 0 {
		t.Fatal("disk admission read payload")
	}
	var b [32]byte
	if _, err := stream.ReadAt(t.Context(), b[:], 700001); err != nil || b[0] != 0x67 {
		t.Fatalf("foreground after disk failure: %x %v", b, err)
	}
	liveReceiving.Lock()
	reserved := owner.diskReserved
	liveReceiving.Unlock()
	if reserved != 0 {
		t.Fatal("failed task leaked disk budget")
	}
}

func TestLiveDiskBudgetReservationIsSharedAndCancellationReleasesWaiter(t *testing.T) {
	_, owner, _, _ := budgetLiveFixture(t, (1<<20)+1024)
	source, _ := sparse.NewSource(bytes.NewReader(make([]byte, 512)), 512, nil)
	release, err := owner.reserveReceiveDisk(t.Context(), source)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		undo, err := owner.reserveReceiveDisk(ctx, source)
		if undo != nil {
			undo()
		}
		done <- err
	}()
	cancel()
	if err := <-done; err != context.Canceled {
		t.Fatalf("budget waiter: %v", err)
	}
	release()
	release()
	undo, err := owner.reserveReceiveDisk(t.Context(), source)
	if err != nil {
		t.Fatal(err)
	}
	undo()
}

func TestLiveForegroundDoesNotWaitForBindingFileIO(t *testing.T) {
	_, owner, ref, _ := budgetLiveFixture(t, 0)
	stream, _, err := owner.Open(t.Context(), ref, "")
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if err := owner.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	owner.metadataMu.Lock()
	unlock := sync.OnceFunc(owner.metadataMu.Unlock)
	defer unlock()
	entered, done := make(chan struct{}), make(chan error, 1)
	go func() { owner.mu.Lock(); close(entered); err := owner.saveLocked(); owner.mu.Unlock(); done <- err }()
	<-entered
	readDone := make(chan error, 1)
	go func() {
		borrow, _, err := owner.Open(t.Context(), ref, "")
		if err == nil {
			var b [1]byte
			_, err = borrow.ReadAt(t.Context(), b[:], 800001)
			borrow.Close()
		}
		readDone <- err
	}()
	select {
	case err := <-readDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("foreground waited for binding file I/O")
	}
	unlock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestLivePrepareQueriesExactRoutesWithoutStartingReception(t *testing.T) {
	storage, owner, ref, payload := budgetLiveFixture(t, 0)
	view := storage.WithLiveOwner(owner)
	names, err := view.RequiredLiveSources(t.Context(), []string{ref.String(), ref.String() + "@source:T"})
	if err != nil || !slices.Equal(names, []string{"", "T"}) {
		t.Fatalf("prepare sources: %v %v", names, err)
	}
	if len(owner.entries) != 0 || payload.reads.Load() != 0 {
		t.Fatal("prepare started reception or read payload")
	}
	stream, _, err := view.OpenLive(t.Context(), ref)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if err := owner.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	reads := payload.reads.Load()
	names, err = view.RequiredLiveSources(t.Context(), []string{ref.String()})
	if err != nil || len(names) != 0 || payload.reads.Load() != reads {
		t.Fatalf("local prepare did I/O: %v %v", names, err)
	}
}
