package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

func TestCheckpointHolderServesBeforeReplayAndReleasesWriter(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	owner, err := diffstore.LockDirectory(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	path := filepath.Join(directory, "diffs", "root.diff")
	disk, err := diffstore.OpenDisk(path, nil, diffstore.DiffInit{CreateSize: 4 * 4096}, diffstore.WithCheckpoint("root", "base"))
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	if err = disk.WaitMaterialized(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = disk.WriteAt(bytes.Repeat([]byte{'a'}, 4096), 0); err != nil {
		t.Fatal(err)
	}
	if err = disk.Discard(4096, 4096); err != nil {
		t.Fatal(err)
	}
	frozen, err := disk.FreezeCheckpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	committed := false
	defer func() {
		if committed {
			frozen.ReleaseProducer()
		} else {
			frozen.Abort()
		}
	}()
	gid, err := resource.NewClientID()
	if err != nil {
		t.Fatal(err)
	}
	producer, err := resource.IdentifyProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	data, err := checkpoint.Identify(frozen.Data)
	if err != nil {
		t.Fatal(err)
	}
	dirty, err := checkpoint.Identify(frozen.Pages.File)
	if err != nil {
		t.Fatal(err)
	}
	d := checkpoint.Disk{ID: checkpoint.DiskID(gid, "root"), Name: "root", Role: "overlay", Info: frozen.Info, Generation: frozen.Generation, Data: data, Dirty: dirty}
	g := checkpoint.Manifest{Version: 1, ID: gid, CheckpointID: "C1", Generation: sandboxfile.NewFrozenGeneration(), SandboxRef: "frozen-E", DirectoryIdentity: owner.Identity, Producer: producer, Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: "sid"}}, Disks: []checkpoint.Disk{d}}
	if err = checkpoint.Commit(directory, g); err != nil {
		t.Fatal(err)
	}
	committed = true
	frozen.Commit()
	dirFD, err := owner.Duplicate()
	if err != nil {
		t.Fatal(err)
	}
	defer dirFD.Close()
	storage, err := NewProcessStorageWithLocalAccess(nil, nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	tasks, cleanup, err := storage.HolderCheckpointTasks(ctx, directory, gid, gid, "local", CheckpointInputs{Directory: dirFD, Disks: map[string]CheckpointDiskFiles{"root": {Data: frozen.Data, Lock: frozen.Lock, Dirty: frozen.Pages.File}}})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	gate := make(chan struct{})
	entered := make(chan struct{})
	save := tasks[0].Save
	tasks[0].Save = func(ctx context.Context, s sparse.Source, r holder.Record) (holder.Completion, fetch.Stream, error) {
		close(entered)
		select {
		case <-gate:
		case <-ctx.Done():
			return holder.Completion{}, nil, ctx.Err()
		}
		return save(ctx, s, r)
	}
	store, err := holder.NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := holder.NewRuntime(store, gid, tasks, false)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.AbortStartup()
	if err = runtime.PrepareSources(ctx); err != nil {
		t.Fatal(err)
	}
	if err = runtime.PrepareListener(); err != nil {
		t.Fatal(err)
	}
	if err = runtime.PublishProvider(); err != nil {
		t.Fatal(err)
	}
	if err = frozen.ReleaseProducer(); err != nil {
		t.Fatal(err)
	}
	owner.Close()
	dirFD.Close()
	done := make(chan error, 1)
	go func() { done <- runtime.Run() }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("save did not enter")
	}
	view, err := storage.openCheckpointMember(ctx, directory, g, d)
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	identity := liveDiffIdentity(g.Generation, g.CheckpointID, view)
	if identity.Anchor == "" {
		t.Fatal("preparing disk has no Live identity")
	}
	check := func() {
		t.Helper()
		p := make([]byte, 3*4096)
		if _, err := view.ReadAt(ctx, p, 0); err != nil {
			t.Fatal(err)
		}
		if p[0] != 'a' || !bytes.Equal(p[4096:], make([]byte, 2*4096)) {
			t.Fatal("frozen values changed")
		}
		for i, kind := range []sparse.RunKind{sparse.Data, sparse.Zero, sparse.Hole} {
			r, err := view.RunAt(uint64(i*4096), 4096)
			if err != nil || r.Kind() != kind {
				t.Fatal("wrong Upper layout", err)
			}
		}
	}
	check()
	state, err := g.State(directory)
	if err != nil || !state.Readable || state.DisksLocal || state.AllLocal {
		t.Fatal("incorrect preparing state", state, err)
	}
	if other, err := diffstore.Open(path, diffstore.Options{}); !errors.Is(err, diffstore.ErrBusy) {
		if other != nil {
			other.Close()
		}
		t.Fatal("holder did not retain writer", err)
	}
	close(gate)
	select {
	case err = <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("save failed to drain readers")
	}
	check()
	state, err = g.State(directory)
	if err != nil || !state.AllLocal || !state.DisksLocal {
		t.Fatal("incorrect completed state", state, err)
	}
	later, err := storage.openCheckpointMember(ctx, directory, g, d)
	if err != nil {
		t.Fatal(err)
	}
	defer later.Close()
	if got := liveDiffIdentity(g.Generation, g.CheckpointID, later); got != identity {
		t.Fatal("Live identity changed at local switch")
	}
	nextOwner, err := diffstore.LockDirectory(directory)
	if err != nil {
		t.Fatal("completed disk held directory", err)
	}
	defer nextOwner.Close()
	writer, err := diffstore.Open(path, diffstore.Options{DiffID: "root", BaseID: "base"})
	if err != nil {
		t.Fatal("completed disk held writer", err)
	}
	defer writer.Close()
	if !writer.CanResume("C1") {
		t.Fatal("completed head not resumable")
	}
	// A missing completion record can be reconstructed without any inherited FDs.
	r, err := store.Read(d.ID)
	if err != nil {
		t.Fatal(err)
	}
	var version checkpoint.DiskVersion
	if err = json.Unmarshal(r.Evidence, &version); err != nil || version.Generation == 0 {
		t.Fatal("missing physical evidence", err)
	}
}
