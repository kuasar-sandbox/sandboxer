package memorycheckpoint

import (
	"bytes"
	"context"
	"errors"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"os"
	"strings"
	"sync/atomic"
	"testing"
)

type legacyTestStream struct {
	sparse.Source
	reads *atomic.Int32
}

func (s *legacyTestStream) Close() error { return nil }
func (s *legacyTestStream) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if s.reads != nil {
		s.reads.Add(1)
	}
	return s.Source.ReadAt(ctx, b, off)
}
func legacyStream(t *testing.T, b []byte, reads *atomic.Int32) fetch.Stream {
	t.Helper()
	source, err := sparse.NewSource(bytes.NewReader(b), uint64(len(b)), nil)
	if err != nil {
		t.Fatal(err)
	}
	return &legacyTestStream{Source: source, reads: reads}
}
func TestLegacyCompletedReadDoesNotRewriteOrScanPayload(t *testing.T) {
	dir := t.TempDir()
	w := testRecord(t, dir)
	payload := bytes.Repeat([]byte{0x53}, 8192)
	if err := w.Update(func(r *CaptureRecord) {
		r.Committed = true
		r.RuntimeRetired = true
		r.FileReady = true
		r.RAMReleased = true
		r.PayloadRef = "file://payload@digest:" + strings.Repeat("b", 64)
		r.SnapshotRef = "snapshot"
		r.SandboxRef = "sandbox"
	}); err != nil {
		t.Fatal(err)
	}
	path := w.Path()
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	w.Close()
	bitmap, err := EncodeMap(&memory.CaptureView{Size: 8192, Materialized: []byte{3}, Dirty: []byte{3}, Released: []byte{0}})
	if err != nil {
		t.Fatal(err)
	}
	var reads atomic.Int32
	options := OpenOptions{Directory: dir, OpenFile: func(_ context.Context, ref string) (fetch.Stream, error) {
		if strings.Contains(ref, "capture.map") {
			return legacyStream(t, bitmap, nil), nil
		}
		return legacyStream(t, payload, &reads), nil
	}}
	descriptor := Descriptor{Version: Version, MemoryID: "mem", CheckpointID: "cp", Size: 8192, MapRef: "file://capture.map@digest:" + strings.Repeat("a", 64)}
	top, err := OpenTop(context.Background(), descriptor, options)
	if err != nil {
		t.Fatal(err)
	}
	defer top.Close()
	if reads.Load() != 0 {
		t.Fatal("opening old completed content scanned payload")
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("read rewrote legacy metadata")
	}
	b := make([]byte, 4096)
	if n, err := top.Reader.ReadAt(b, 4096); err != nil || n != len(b) || !bytes.Equal(b, payload[4096:]) {
		t.Fatalf("local read %d %v", n, err)
	}
	if err := DeleteCheckpoint(context.Background(), dir, Reference{CheckpointID: "cp", MemoryID: "mem"}); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenTop(context.Background(), descriptor, options); !errors.Is(err, ErrDeleted) {
		t.Fatalf("deleted reopen: %v", err)
	}
	if n, err := top.Reader.ReadAt(b, 0); err != nil || n != len(b) {
		t.Fatalf("existing reader lost on logical delete: %d %v", n, err)
	}
}
func TestLegacyActiveCannotRecoverOrOpenAfterUpgrade(t *testing.T) {
	dir := t.TempDir()
	w := testRecord(t, dir)
	if err := w.Update(func(r *CaptureRecord) {
		r.Committed = true
		r.RuntimeRetired = true
		r.SnapshotRef = "snapshot"
		r.SandboxRef = "sandbox"
	}); err != nil {
		t.Fatal(err)
	}
	r, path := w.Read(), w.Path()
	w.Close()
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	descriptor := Descriptor{Version: Version, MemoryID: "mem", CheckpointID: "cp", Size: 4096, MapRef: "file://capture.map@digest:" + strings.Repeat("a", 64)}
	_, err = OpenTop(context.Background(), descriptor, OpenOptions{Directory: dir, OpenFile: func(context.Context, string) (fetch.Stream, error) {
		t.Error("active old source reached carrier opener")
		return nil, ErrLegacyActive
	}})
	if !errors.Is(err, ErrLegacyActive) {
		t.Fatalf("old active read: %v", err)
	}
	if _, err := RecoverMemoryRelease(context.Background(), path, r); !errors.Is(err, ErrLegacyActive) {
		t.Fatalf("old active recovery: %v", err)
	}
	if _, err := DiscardCapture(context.Background(), dir, r.Producer, r.CheckpointID); !errors.Is(err, ErrLegacyActive) {
		t.Fatalf("old active discard: %v", err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("upgrade forged legacy physical release")
	}
}
