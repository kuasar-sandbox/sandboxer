package artifact

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

type memoryGCCompletingFetcher struct {
	reportSpyFetcher
	complete func() error
}

func (f *memoryGCCompletingFetcher) OpenManifest(ctx context.Context, key store.ContentKey) (fetch.Stream, error) {
	if complete := f.complete; complete != nil {
		f.complete = nil
		if err := complete(); err != nil {
			return nil, err
		}
	}
	return f.reportSpyFetcher.OpenManifest(ctx, key)
}

func TestCheckpointGCRetriesMemoryCompletionDuringKeepPlan(t *testing.T) {
	ctx := context.Background()
	f := newVersionFixture(t)
	f.captureIdentity = memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: "sid"}}
	parent, _ := f.capture(t, "C1", "", "abcd", 3, 3, 0)
	f.skipCompletion = true
	current, pending := f.capture(t, "C2", parent, "wxyz", 1, 1, 0)
	if pending.Complete {
		t.Fatal("fixture already completed")
	}

	// Snapshot metadata is visited before E. Complete the real saved version
	// when E opens, after this pass has retained the temporary parent edge.
	runtime, _ := publishPortable(t, "")
	source, err := sandboxfile.BuildSource(publishSource(t, bytes.Repeat([]byte{7}, 4096)), nil, runtime)
	if err != nil {
		t.Fatal(err)
	}
	eref := "manifest://" + strings.Repeat("a", 64)
	key, err := manifest.ParseKeyRef(eref)
	if err != nil {
		t.Fatal(err)
	}
	completed := false
	spy := &memoryGCCompletingFetcher{reportSpyFetcher: reportSpyFetcher{source: source, key: key}}
	spy.complete = func() error {
		record, err := f.storage.recoverMemoryCompletion(ctx, f.directory, pending)
		completed = err == nil && record.Complete
		return err
	}
	f.storage.fetcher = &onDemandManifestFetcher{inner: spy}
	c := Checkpoint{Directory: f.directory, SandboxID: "sid", SnapshotRef: current, SandboxRef: eref, Retain: []CheckpointSource{}}
	err = f.storage.CleanupCheckpoint(ctx, c)
	if !completed {
		t.Fatalf("completion did not race the keep plan: %v", err)
	}
	old, errParse := manifest.ParseRef(parent)
	if errParse != nil {
		t.Fatal(errParse)
	}
	oldPath := filepath.Join(f.directory, old.Path)
	if _, statErr := os.Stat(oldPath); statErr != nil {
		t.Fatalf("first plan lost its temporary parent: %v", statErr)
	}
	if !errors.Is(err, ErrCheckpointMemoryReadersBusy) {
		t.Fatalf("stale parent retained without GC retry: %v", err)
	}

	// The existing caller retries this result without another Pause/Resume.
	// A fresh plan must collect C1 while leaving C2 readable and cumulative.
	if err := f.storage.CleanupCheckpoint(ctx, c); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(oldPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("obsolete parent survived retry: %v", err)
	}
	opened := f.open(t, current)
	defer opened.Close()
	for page, want := range []byte{'w', 'b'} {
		data := make([]byte, 1)
		if _, err := opened.Memory.ReadAt(ctx, data, uint64(page*4096)); err != nil || data[0] != want {
			t.Fatalf("page %d: %q %v, want %q", page, data, err, want)
		}
	}
}
