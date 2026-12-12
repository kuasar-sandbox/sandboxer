package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

func TestCheckpointFollowerRunsAndPreflightsBeforeReplay(t *testing.T) {
	testCheckpointFollowerReplay(t, false)
}
func TestCheckpointFollowerSaveFailureWakesWaitersAndKeepsFrozenReads(t *testing.T) {
	testCheckpointFollowerReplay(t, true)
}
func TestCheckpointFollowerUnrecordedSaveFailureWakesWaiters(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires directory permission denial")
	}
	testCheckpointFollowerReplay(t, true, true)
}
func testCheckpointFollowerReplay(t *testing.T, failSave bool, failRecord ...bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	directory := t.TempDir()
	owner, err := diffstore.LockDirectory(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	portable, err := snapshotTestLivePortable(t).Checkpointed("")
	if err != nil {
		t.Fatal(err)
	}
	baseID := artifact.DiffCheckpointBaseID(portable.Boot.Root)
	path := filepath.Join(directory, "diffs", "root.diff")
	disk, err := diffstore.OpenDisk(path, nil, diffstore.DiffInit{CreateSize: 4 * 4096}, diffstore.WithCheckpoint("root", baseID))
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	if err = disk.WaitMaterialized(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = disk.WriteAt(bytes.Repeat([]byte{'i'}, 4096), 3*4096); err != nil {
		t.Fatal(err)
	}
	if err = disk.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	page := bytes.Repeat([]byte{'a'}, 4096)
	page[1024+0x38] = 0x53
	page[1024+0x39] = 0xef
	if _, err = disk.WriteAt(page, 0); err != nil {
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
	gid, _ := resource.NewClientID()
	producer, _ := resource.IdentifyProcess(os.Getpid())
	data, _ := checkpoint.Identify(frozen.Data)
	dirty, _ := checkpoint.Identify(frozen.Pages.File)
	member := checkpoint.Disk{ID: checkpoint.DiskID(gid, "root"), Name: "root", Role: "overlay", Info: frozen.Info, Generation: frozen.Generation, Data: data, Dirty: dirty}
	g := checkpoint.Manifest{Version: 1, ID: gid, CheckpointID: "C1", Generation: sandboxfile.NewFrozenGeneration(), SandboxRef: "frozen-E", DirectoryIdentity: owner.Identity, Producer: producer,
		Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: "sid"}}, Disks: []checkpoint.Disk{member}}
	if err = checkpoint.Commit(directory, g); err != nil {
		t.Fatal(err)
	}
	committed = true
	frozen.Commit()
	fd, err := owner.Duplicate()
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()
	storage, err := artifact.NewProcessStorageWithLocalAccess(nil, nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	tasks, cleanup, err := storage.HolderCheckpointTasks(ctx, directory, gid, gid, "local", artifact.CheckpointInputs{Directory: fd, Disks: map[string]artifact.CheckpointDiskFiles{"root": {Data: frozen.Data, Lock: frozen.Lock, Dirty: frozen.Pages.File}}})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	gate := make(chan struct{})
	var gateOnce sync.Once
	unblock := func() { gateOnce.Do(func() { close(gate) }) }
	defer unblock()
	entered := make(chan struct{})
	var saveEntered sync.Once
	save := tasks[0].Save
	tasks[0].Save = func(ctx context.Context, s sparse.Source, r holder.Record) (holder.Completion, fetch.Stream, error) {
		saveEntered.Do(func() { close(entered) })
		select {
		case <-gate:
		case <-ctx.Done():
			return holder.Completion{}, nil, ctx.Err()
		}
		if failSave {
			return holder.Completion{}, nil, fmt.Errorf("injected named checkpoint save: %w", syscall.ENOSPC)
		}
		return save(ctx, s, r)
	}
	records, _ := holder.NewStore(directory)
	h, err := holder.NewRuntime(records, gid, tasks, false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.AbortStartup()
	if err = h.PrepareSources(ctx); err != nil {
		t.Fatal(err)
	}
	if err = h.PrepareListener(); err != nil {
		t.Fatal(err)
	}
	if err = h.PublishProvider(); err != nil {
		t.Fatal(err)
	}
	if err = frozen.ReleaseProducer(); err != nil {
		t.Fatal(err)
	}
	owner.Close()
	fd.Close()
	hDone := make(chan error, 1)
	go func() { hDone <- h.Run() }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cp := &sandboxfile.Checkpoint{Version: 3, CheckpointID: g.CheckpointID, Generation: g.Generation, Holder: gid, Root: sandboxfile.CheckpointDisk{DiffID: "root"}}
	pins, err := storage.PinDiffCheckpoints(ctx, directory, cp)
	if err != nil {
		t.Fatal(err)
	}
	defer pins.Close()
	f, ids, err := PrepareCheckpointFollower(ctx, storage, pins, directory, "sid", nil, portable)
	if err != nil || f == nil {
		t.Fatal("follower", err)
	}
	defer f.Close()
	if len(ids) != 1 || ids[0] != "root" {
		t.Fatal(ids)
	}
	binding := CheckpointDiskBinding{DiffID: "root", BaseID: baseID, Path: path, Follower: f}
	// A hidden active path makes an accidental preflight/read open fail. The Holder
	// continues serving through the already inherited descriptors.
	hidden := path + ".hidden"
	if err = os.Rename(path, hidden); err != nil {
		t.Fatal(err)
	}
	defer os.Rename(hidden, path)
	if ids, err := pins.FrozenIDs(directory, portable); err != nil || len(ids) != 1 || ids[0] != "root" {
		t.Fatalf("metadata selection touched active DIFF: %v %v", ids, err)
	}
	if err = binding.ValidateFilesystem(ctx, nil); err != nil {
		t.Fatal("preflight touched active DIFF", err)
	}
	cache, err := diffstore.NewCache(2*4096, 2*4096)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	r2, err := f.Open(ctx, binding, nil, diffstore.WithCheckpoint("root", baseID), diffstore.WithCache(cache))
	if err != nil {
		t.Fatal(err)
	}
	defer r2.Close()
	if _, err = r2.WriteAt([]byte("R2"), 11); err != nil {
		t.Fatal(err)
	}
	if err = r2.Discard(4096, 4096); err != nil {
		t.Fatal(err)
	}
	// Delay Start until H1 has released the directory; the claim still belongs to R2.
	short, stop := context.WithTimeout(ctx, 25*time.Millisecond)
	if err = f.Wait(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("activated while replay blocked", err)
	}
	stop()
	p := make([]byte, 4096)
	if _, err = r2.ReadAt(p, 0); err != nil || !bytes.Equal(p[11:13], []byte("R2")) || p[13] != 'a' {
		t.Fatal("private cache view", err)
	}
	old := make([]byte, 4096)
	if _, err = pins.Root.ReadAt(ctx, old, 0); err != nil || old[11] != 'a' {
		t.Fatal("C1 polluted", err)
	}
	if err = os.Rename(hidden, path); err != nil {
		t.Fatal(err)
	}
	if len(failRecord) > 0 && failRecord[0] {
		recordsDir := filepath.Join(directory, ".holder")
		if err := os.Chmod(recordsDir, 0500); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(recordsDir, 0700)
	}
	unblock()
	if failSave {
		blocked := make(chan error, 1)
		go func() { _, err := r2.WriteAtContext(ctx, []byte{1}, 2*4096); blocked <- err }()
		f.Start()
		err := f.Wait(ctx)
		if err == nil || !strings.Contains(err.Error(), member.ID) || !strings.Contains(err.Error(), "named checkpoint") {
			t.Fatalf("missing member/stage error: %v", err)
		}
		select {
		case err := <-blocked:
			if err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("cache waiter did not receive save failure: %v", err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if len(failRecord) > 0 && failRecord[0] {
			r, err := records.Read(member.ID)
			if err != nil || r.Error != "" {
				t.Fatalf("fault did not block durable error record: %+v %v", r, err)
			}
		}
		if _, err := pins.Root.ReadAt(ctx, old, 0); err != nil || old[11] != 'a' {
			t.Fatalf("save failure discarded frozen input: %v", err)
		}
		if _, err := pins.Root.ReadAt(ctx, old, 3*4096); err != nil || !bytes.Equal(old, bytes.Repeat([]byte{'i'}, 4096)) {
			t.Fatalf("save failure discarded inherited input: %v", err)
		}
		return
	}
	select {
	case err = <-hDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if second, _, err := PrepareCheckpointFollower(ctx, storage, pins, directory, "sid", nil, portable); !errors.Is(err, diffstore.ErrBusy) {
		if second != nil {
			second.Close()
		}
		t.Fatalf("live claim bypassed by all-local reopen: %v", err)
	}
	locked, err := diffstore.LockExistingDirectory(directory)
	if err != nil {
		t.Fatal(err)
	}
	_, err = pins.ReopenIDs(directory, portable)
	locked.Close()
	if !errors.Is(err, diffstore.ErrBusy) {
		t.Fatalf("reopen under owner bypassed claim: %v", err)
	}
	f.Start()
	if err = f.Wait(ctx); err != nil {
		t.Fatal("takeover", err)
	}
	if f.Owner() == nil {
		t.Fatal("missing directory owner")
	}
	if err = r2.Checkpoint(ctx, "C2"); err != nil {
		t.Fatal(err)
	}
	v, err := r2.OpenCheckpoint(ctx, "C2")
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	if _, err = v.ReadAt(ctx, p, 0); err != nil || !bytes.Equal(p[11:13], []byte("R2")) {
		t.Fatal("cache lost at takeover", err)
	}
	if _, err = pins.Root.ReadAt(ctx, old, 0); err != nil || old[11] != 'a' {
		t.Fatal("old checkpoint changed after takeover", err)
	}
}

func TestCheckpointFollowerNewDestinationUsesMaterialization(t *testing.T) {
	source := t.TempDir()
	destination := filepath.Join(t.TempDir(), "new-sandbox", "checkpoint")
	pins := &artifact.PinnedDiffCheckpoints{Directory: source, Group: &checkpoint.Manifest{}}
	follower, ids, err := PrepareCheckpointFollower(context.Background(), nil, pins, destination, "sid", nil, nil)
	if err != nil || follower != nil || ids != nil {
		t.Fatalf("new directory inherited source writer: %v %v %v", follower, ids, err)
	}
	if _, err := os.Lstat(filepath.Dir(destination)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("preflight created a target directory: %v", err)
	}
}
