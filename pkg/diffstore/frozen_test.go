package diffstore

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"golang.org/x/sys/unix"
)

func TestFrozenDiskHandoffKeepsWriterAndFrozenUpper(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	owner, err := LockDirectory(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	path := filepath.Join(dir, "diffs", "disk.diff")
	cow := checkpointCOW(t, path, &fakeReader{data: bytes.Repeat([]byte{'b'}, 4*4096)}, 4*4096, false)
	if err = cow.WaitMaterialized(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = cow.WriteAt(bytes.Repeat([]byte{'x'}, 4096), 2*4096); err != nil {
		t.Fatal(err)
	}
	if _, err = cow.WriteAt(bytes.Repeat([]byte{'d'}, 4096), 3*4096); err != nil {
		t.Fatal(err)
	}
	if err = cow.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err = cow.cache.pauseWorker(ctx, cow); err != nil {
		t.Fatal(err)
	}
	if _, err = cow.WriteAt([]byte("capture"), 19); err != nil {
		t.Fatal(err)
	}
	if err = cow.Discard(2*4096, 4096); err != nil {
		t.Fatal(err)
	}
	frozen, err := cow.FreezeCheckpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if !frozen.closed {
			if frozen.committed {
				frozen.ReleaseProducer()
			} else {
				frozen.Abort()
			}
		}
	}()
	if frozen.Pages.Count() != 2 {
		t.Fatalf("dirty count=%d", frozen.Pages.Count())
	}
	if _, err = frozen.Pages.File.WriteAt([]byte{1}, 0); !errors.Is(err, unix.EPERM) {
		t.Fatalf("unsealed package: %v", err)
	}
	if other, err := Open(path, Options{}); !errors.Is(err, ErrBusy) {
		if other != nil {
			other.Close()
		}
		t.Fatalf("writer gap before adoption: %v", err)
	}
	dirFD, err := owner.Duplicate()
	if err != nil {
		t.Fatal(err)
	}
	defer dirFD.Close()
	holderOwner, err := AdoptDirectory(dir, owner.Identity, dirFD)
	if err != nil {
		t.Fatal(err)
	}
	defer holderOwner.Close()
	writer, err := AdoptWriter(path, frozen.Data, frozen.Lock, Options{DiffID: frozen.Info.DiffID, BaseID: frozen.Info.BaseID, LogicalSize: 4 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	pack, err := OpenFrozenPages(frozen.Pages.File, 4*4096)
	if err != nil {
		t.Fatal(err)
	}
	defer pack.Close()
	before := writer.Stats()
	upper, err := pack.FrozenUpper(writer)
	if err != nil {
		t.Fatal(err)
	}
	// The sealed Data, Hole and overlaid Zero need neither the persisted
	// mapping tree nor its cached root. Block 3 is the first payload query.
	for i, kind := range []sparse.RunKind{sparse.Data, sparse.Hole, sparse.Zero} {
		run, err := upper.RunAt(uint64(i)*PageSize, upper.Size())
		if err != nil || run.Kind() != kind || run.End() != uint64(i+1)*PageSize {
			t.Fatalf("frozen run %d: %v %v", i, run, err)
		}
	}
	if after := writer.Stats(); after.IndexRead != before.IndexRead || after.CacheHits != before.CacheHits || after.DataRead != before.DataRead {
		t.Fatalf("frozen coverage visited persisted mappings: before=%+v after=%+v", before, after)
	}
	check := func() {
		t.Helper()
		bitmap, err := upper.PresenceBitmap(ctx)
		if err != nil || !bytes.Equal(bitmap, []byte{0b1101}) {
			t.Fatalf("lost dirty Data, Zero or committed coverage: %x %v", bitmap, err)
		}
		clear(bitmap) // Caller mutation must not affect this or any subsequent lookup.
		want := bytes.Repeat([]byte{'b'}, 4096)
		copy(want[19:], []byte("capture"))
		p := make([]byte, 4*4096)
		if _, err := upper.ReadAt(ctx, p, 0); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(p[:4096], want) || !bytes.Equal(p[4096:3*4096], make([]byte, 2*4096)) || !bytes.Equal(p[3*4096:], bytes.Repeat([]byte{'d'}, 4096)) {
			t.Fatal("frozen Upper changed or consulted Base")
		}
		for i, kind := range []sparse.RunKind{sparse.Data, sparse.Hole, sparse.Zero, sparse.Data} {
			r, err := upper.RunAt(uint64(i*4096), 4096)
			if err != nil || r.Kind() != kind {
				t.Fatalf("kind %d: %v %v", i, r, err)
			}
		}
	}
	check()
	frozen.Commit()
	if err = frozen.Abort(); err == nil {
		t.Fatal("committed writer resumed")
	}
	if err = frozen.ReleaseProducer(); err != nil {
		t.Fatal(err)
	}
	if err = owner.Close(); err != nil {
		t.Fatal(err)
	}
	dirFD.Close()
	if other, err := Open(path, Options{}); !errors.Is(err, ErrBusy) {
		if other != nil {
			other.Close()
		}
		t.Fatalf("writer gap after producer exit: %v", err)
	}
	if other, err := LockDirectory(dir); !errors.Is(err, ErrBusy) {
		if other != nil {
			other.Close()
		}
		t.Fatalf("directory gap after producer exit: %v", err)
	}
	check()
	if err = pack.Replay(ctx, writer); err != nil {
		t.Fatal(err)
	}
	check()
	if err = writer.Checkpoint(ctx, "C1"); err != nil {
		t.Fatal(err)
	}
	view, err := writer.Export(ctx, "C1")
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	if err = writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err = holderOwner.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := Open(path, Options{DiffID: frozen.Info.DiffID, BaseID: frozen.Info.BaseID})
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	if !next.CanResume("C1") {
		t.Fatal("successor cannot reopen completed version")
	}
	p := make([]byte, 7)
	if _, err = view.ReadAt(ctx, p, 19); err != nil || string(p) != "capture" {
		t.Fatal("fixed reader did not survive writer transfer", err)
	}
}

func TestFrozenDiskAbortPreservesDirtyCache(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "active.diff")
	cow := checkpointCOW(t, path, nil, 4*4096, false)
	if err := cow.WaitMaterialized(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cow.cache.pauseWorker(ctx, cow); err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte{'a'}, 4096)
	if _, err := cow.WriteAt(want, 0); err != nil {
		t.Fatal(err)
	}
	before := cow.versions.store.Stats().DataWritten
	f, err := cow.FreezeCheckpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := cow.versions.store.Stats().DataWritten; got != before {
		t.Fatal("freeze synchronously drained dirty data")
	}
	if err = f.Abort(); err != nil {
		t.Fatal(err)
	}
	if err = cow.Checkpoint(ctx, "after-abort"); err != nil {
		t.Fatal(err)
	}
	v, err := cow.Export(ctx, "after-abort")
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	got := readExport(t, v)
	if !bytes.Equal(got[:4096], want) {
		t.Fatal("abort lost original cache")
	}
}

func TestFrozenCleanDiskDoesNotAllocateDirtyMemfd(t *testing.T) {
	ctx := context.Background()
	cow := checkpointCOW(t, filepath.Join(t.TempDir(), "clean.diff"), nil, 4*4096, false)
	defer cow.Close()
	if err := cow.WaitMaterialized(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cow.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	frozen, err := cow.FreezeCheckpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer frozen.Abort()
	if frozen.Pages.File != nil || frozen.Pages.Count() != 0 || frozen.Generation == 0 {
		t.Fatal("clean disk allocated a pack or lost its version identity")
	}
	pack, err := OpenFrozenPages(nil, 4*4096)
	if err != nil {
		t.Fatal(err)
	}
	defer pack.Close()
	if pack.Count() != 0 {
		t.Fatal("empty pack acquired pages")
	}
}
