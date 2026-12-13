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
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

func TestCheckpointFollowerRunsAndPreflightsBeforeReplay(t *testing.T) {
	testCheckpointFollowerReplay(t, false)
}
func TestCheckpointFollowerRetiresBeforePhysicalCleanup(t *testing.T) {
	testCheckpointFollowerReplay(t, false, followerReplayOptions{retireWithMemory: true})
}
func TestCheckpointFollowerSaveFailureWakesWaitersAndKeepsFrozenReads(t *testing.T) {
	testCheckpointFollowerReplay(t, true)
}
func TestCheckpointFollowerUnrecordedSaveFailureWakesWaiters(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires directory permission denial")
	}
	testCheckpointFollowerReplay(t, true, followerReplayOptions{failRecord: true})
}

func TestCheckpointFollowerSymlinkDirectory(t *testing.T) {
	for _, alias := range []string{"base-root", "sandbox-directory"} {
		for _, local := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/local=%t", alias, local), func(t *testing.T) {
				testCheckpointFollowerReplay(t, false, followerReplayOptions{symlink: alias, localBeforeFollow: local})
			})
		}
	}
}

type followerReplayOptions struct {
	symlink               string
	localBeforeFollow     bool
	retireWithMemory      bool
	failRecord            bool
	statusDelay           time.Duration
	persistentStatusDelay bool
}
type delayedCheckpointStatus struct {
	*holder.Runtime
	delay      time.Duration
	persistent bool
	calls      atomic.Int32
	entered    chan struct{}
}

func (d *delayedCheckpointStatus) SaveError(id string) string {
	first := d.calls.Add(1) == 1
	if first {
		close(d.entered)
	}
	if first || d.persistent {
		time.Sleep(d.delay)
	}
	return d.Runtime.SaveError(id)
}
func TestCheckpointFollowerStatusDelay(t *testing.T) {
	for _, delay := range []time.Duration{10 * time.Millisecond, 1200 * time.Millisecond} {
		t.Run(delay.String(), func(t *testing.T) { testCheckpointFollowerReplay(t, false, followerReplayOptions{statusDelay: delay}) })
	}
}
func TestCheckpointFollowerPersistentStatusTimeoutIsBounded(t *testing.T) {
	testCheckpointFollowerReplay(t, false, followerReplayOptions{statusDelay: 1200 * time.Millisecond, persistentStatusDelay: true})
}
func testCheckpointFollowerReplay(t *testing.T, failSave bool, options ...followerReplayOptions) {
	var opts followerReplayOptions
	if len(options) > 0 {
		opts = options[0]
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	directory := t.TempDir()
	if opts.symlink != "" {
		directory = filepath.Join(directory, "sandbox", "checkpoint")
		if err := os.MkdirAll(directory, 0700); err != nil {
			t.Fatal(err)
		}
	}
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
	var delayed *delayedCheckpointStatus
	if opts.statusDelay > 0 {
		delayed = &delayedCheckpointStatus{Runtime: h, delay: opts.statusDelay, persistent: opts.persistentStatusDelay, entered: make(chan struct{})}
		proxy, err := holder.Listen(records, gid, delayed)
		if err != nil {
			t.Fatal(err)
		}
		defer proxy.Close()
		p := proxy.Provider()
		if err = records.Update(member.ID, gid, func(r *holder.Record) error { r.Provider = &p; return nil }); err != nil {
			t.Fatal(err)
		}
	} else {
		if err = h.PrepareListener(); err != nil {
			t.Fatal(err)
		}
		if err = h.PublishProvider(); err != nil {
			t.Fatal(err)
		}
	}
	if err = frozen.ReleaseProducer(); err != nil {
		t.Fatal(err)
	}
	owner.Close()
	fd.Close()
	hDone := make(chan error, 1)
	go func() { hDone <- h.Run() }()
	defer func() {
		unblock()
		cleanupCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		for {
			r, err := records.Read(member.ID)
			if err != nil {
				t.Error(err)
				return
			}
			if r.Complete {
				break
			}
			err = records.MarkDeleting(member.ID, false)
			if errors.Is(err, holder.ErrInUse) && cleanupCtx.Err() == nil {
				time.Sleep(time.Millisecond)
				continue
			}
			if err != nil {
				t.Error(err)
				return
			}
			if err = h.Delete(cleanupCtx, member.ID); err != nil {
				t.Error(err)
				return
			}
			break
		}
		_ = h.Run()
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err = records.Update(gid, gid, func(r *holder.Record) error { r.ExecutionRetired = true; return nil }); err != nil {
		t.Fatal(err)
	}
	capture, err := artifact.ReadCheckpointCapture(ctx, directory, artifact.CurrentRun{SandboxID: "sid"}, g.CheckpointID, gid)
	if err != nil || capture == nil || !capture.RuntimeRetired || capture.FileReady || capture.Lost() {
		t.Fatalf("readable group did not allow early retirement: %+v %v", capture, err)
	}
	holderFinished := false
	if opts.localBeforeFollow {
		unblock()
		select {
		case err = <-hDone:
			if err != nil {
				t.Fatal(err)
			}
			holderFinished = true
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	restoreDirectory := directory
	if opts.symlink != "" {
		alias := filepath.Join(t.TempDir(), "alias")
		target := filepath.Dir(directory)
		if opts.symlink == "base-root" {
			target = filepath.Dir(target)
		}
		if err := os.Symlink(target, alias); err != nil {
			t.Fatal(err)
		}
		restoreDirectory = filepath.Join(alias, "checkpoint")
		if opts.symlink == "base-root" {
			restoreDirectory = filepath.Join(alias, "sandbox", "checkpoint")
		}
	}
	cp := &sandboxfile.Checkpoint{Version: 3, CheckpointID: g.CheckpointID, Generation: g.Generation, Holder: gid, Root: sandboxfile.CheckpointDisk{DiffID: "root"}}
	pins, err := storage.PinDiffCheckpoints(ctx, directory, cp)
	if err != nil {
		t.Fatal(err)
	}
	defer pins.Close()
	f, ids, err := PrepareCheckpointFollower(ctx, storage, pins, restoreDirectory, "sid", nil, portable)
	if err != nil || f == nil {
		t.Fatal("follower", err)
	}
	defer f.Close()
	if len(ids) != 1 || ids[0] != "root" {
		t.Fatal(ids)
	}
	plan, err := PrepareCheckpointDiskPlan(&config.SandboxConfig{}, portable, restoreDirectory, ids)
	if err != nil {
		t.Fatal(err)
	}
	plan.SetFollower(f)
	binding := plan.Disks[0]
	// A hidden active path makes an accidental preflight/read open fail. The Holder
	// continues serving through the already inherited descriptors.
	hidden := path + ".hidden"
	if !opts.localBeforeFollow {
		if err = os.Rename(path, hidden); err != nil {
			t.Fatal(err)
		}
		defer os.Rename(hidden, path)
	}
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
	fatal := make(chan error, 1)
	cache.SetFatalHandler(func(err error) {
		select {
		case fatal <- err:
		default:
		}
	})
	if opts.symlink != "" {
		for _, wrong := range []CheckpointDiskBinding{
			{DiffID: binding.DiffID, BaseID: "other-base", Path: binding.Path},
			{DiffID: binding.DiffID, BaseID: binding.BaseID, Path: filepath.Join(filepath.Dir(binding.Path), "other.diff")},
		} {
			if d, err := f.Open(ctx, wrong, nil, diffstore.WithCheckpoint("root", baseID)); !errors.Is(err, holder.ErrConflict) {
				if d != nil {
					d.Close()
				}
				t.Fatalf("mismatched disk binding accepted: %v", err)
			}
		}
	}
	r2, err := plan.OpenDisk(ctx, binding.Path, nil, diffstore.DiffInit{}, diffstore.WithCheckpoint("root", baseID), diffstore.WithCache(cache))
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
	if !opts.localBeforeFollow {
		if err = os.Rename(hidden, path); err != nil {
			t.Fatal(err)
		}
	}
	if opts.failRecord {
		recordsDir := filepath.Join(directory, ".holder")
		if err := os.Chmod(recordsDir, 0500); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(recordsDir, 0700)
	}
	if delayed != nil {
		f.Start()
		select {
		case <-delayed.entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if !opts.persistentStatusDelay {
			go func() { time.Sleep(opts.statusDelay + 50*time.Millisecond); unblock() }()
		}
		err := f.Wait(ctx)
		if opts.persistentStatusDelay {
			if !errors.Is(err, holder.ErrUnavailable) || !strings.Contains(err.Error(), "after 3 probes") || delayed.calls.Load() < 3 || ctx.Err() != nil {
				t.Fatalf("persistent status silence was not bounded after retries: calls=%d err=%v", delayed.calls.Load(), err)
			}
			select {
			case <-fatal:
			case <-ctx.Done():
				t.Fatal("fatal callback missing")
			}
			if _, err := pins.Root.ReadAt(ctx, old, 0); err != nil || old[11] != 'a' {
				t.Fatalf("timeout discarded frozen input: %v", err)
			}
			return
		}
		if err != nil {
			t.Fatalf("isolated status delay failed healthy takeover: %v", err)
		}
		select {
		case err := <-fatal:
			t.Fatalf("healthy successor received fatal callback: %v", err)
		default:
		}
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
		if opts.failRecord {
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
	if !holderFinished {
		select {
		case err = <-hDone:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if delayed == nil {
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
	if opts.retireWithMemory {
		testFollowerRetirement(t, ctx, plan, r2)
	}
}

func testFollowerRetirement(t *testing.T, ctx context.Context, plan *CheckpointDiskPlan, disk *diffstore.Disk) {
	t.Helper()
	// Run prepares the cold follower outside Launch. Its deferred Close runs
	// only after WaitRun joins physical cleanup, which can outlive retirement.
	f := plan.Following()
	exited := make(chan struct{})
	r := &Runtime{
		spec:       RuntimeSpec{checkpointPlan: plan},
		disks:      []runtimeOwnedDisk{{cow: disk}},
		exitDone:   make(chan struct{}),
		memorySave: &checkpointMemorySave{directory: f.directory, chExited: exited, cleanupDone: make(chan struct{})},
	}
	defer func() {
		close(exited)
		if err := r.WaitMemorySave(ctx); err != nil {
			t.Error(err)
		}
	}()
	go r.finishExit(ExitResult{})
	select {
	case <-r.exitDone:
		if r.exit.Err != nil {
			t.Fatal(r.exit.Err)
		}
	case <-ctx.Done():
		t.Fatal("retirement waited for physical cleanup")
	}
	if err := checkpoint.CheckSuccessor(f.directory, f.group.ID, f.claim); !errors.Is(err, holder.ErrStale) {
		t.Errorf("retired runtime kept its successor claim: %v", err)
	}
	next, err := diffstore.LockExistingDirectory(f.directory)
	if err != nil {
		t.Fatal("immediate resume could not acquire the checkpoint directory", err)
	}
	defer next.Close()
	if err := f.Close(); err != nil {
		t.Fatal("deferred follower cleanup", err)
	}
	if err := next.Validate(); err != nil {
		t.Fatal("deferred cleanup affected the next owner", err)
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
