package diffstore

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestFollowingDiskWritesStayPrivateUntilGroupTakeover(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	owner, err := LockDirectory(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	var disks []*Disk
	var writers []*Store
	var generations = map[string]uint64{}
	for _, id := range []string{"a", "b"} {
		path := filepath.Join(dir, "diffs", id+".diff")
		store, err := Create(path, Options{DiffID: id, BaseID: "base", LogicalSize: 4 * 4096})
		if err != nil {
			t.Fatal(err)
		}
		writers = append(writers, store)
		defer store.Close()
		if _, err = store.WriteAt(bytes.Repeat([]byte{'a'}, 4096), 0); err != nil {
			t.Fatal(err)
		}
		if err = store.Discard(ctx, 4096, 4096); err != nil {
			t.Fatal(err)
		}
		if err = store.Checkpoint(ctx, "C1"); err != nil {
			t.Fatal(err)
		}
		v, err := store.Export(ctx, "C1")
		if err != nil {
			t.Fatal(err)
		}
		generations[id] = v.FrozenGeneration()
		cache, err := NewCache(2*4096, 2*4096)
		if err != nil {
			t.Fatal(err)
		}
		defer cache.Close()
		disk, err := OpenFollowingDisk(FollowingDisk{Path: path, CheckpointID: "C1", DiffID: id, BaseID: "base", Size: 4 * 4096, Upper: v}, &fakeReader{data: bytes.Repeat([]byte{'b'}, 4*4096)}, WithCheckpoint(id, "base"), WithCache(cache))
		if err != nil {
			t.Fatal(err)
		}
		disks = append(disks, disk)
		defer disk.Close()
		// Data, explicit Zero and Hole->Base are all read without an active writer.
		p := make([]byte, 3*4096)
		if _, err = disk.ReadAt(p, 0); err != nil {
			t.Fatal(err)
		}
		if p[0] != 'a' || p[4096] != 0 || p[8192] != 'b' {
			t.Fatal("incorrect frozen/base layering")
		}
		if _, err = disk.WriteAt([]byte("new"), 17); err != nil {
			t.Fatal(err)
		}
		if err = disk.Discard(2*4096, 4096); err != nil {
			t.Fatal(err)
		}
		if !store.CanResume("C1") {
			t.Fatal("private write invalidated old Current")
		}
	}
	deadline, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	_, err = disks[0].WriteAtContext(deadline, []byte("full"), 3*4096)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cache pressure not cancellable: %v", err)
	}
	// Failed partial acquisition must not enable the first disk's worker.
	writers[0].Close()
	if err = TakeoverDisks(ctx, owner, disks, generations); !errors.Is(err, ErrBusy) {
		t.Fatalf("expected held second writer: %v", err)
	}
	if !disks[0].ownershipPending() || !disks[1].ownershipPending() {
		t.Fatal("partial group activated")
	}
	// A writer waiting for cache space must not hold any lock required by takeover.
	blocked := make(chan error, 1)
	go func() { _, e := disks[0].WriteAt([]byte("after"), 3*4096); blocked <- e }()
	writers[1].Close()
	if err = TakeoverDisks(ctx, owner, disks, generations); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-blocked:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("takeover blocked by full cache")
	}
	for _, disk := range disks {
		if err = disk.WaitOwnership(ctx); err != nil {
			t.Fatal(err)
		}
		if err = disk.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		p := make([]byte, 4096)
		if _, err = disk.ReadAt(p, 0); err != nil || string(p[17:20]) != "new" || p[0] != 'a' {
			t.Fatal("lost private partial write", err)
		}
		if disk.CanResumeCheckpoint("C1") {
			t.Fatal("modified current remained resumable")
		}
		view, err := disk.OpenCheckpoint(ctx, "C1")
		if err != nil {
			t.Fatal(err)
		}
		old := readExport(t, view)
		view.Close()
		if old[17] != 'a' || old[8192] != 0 {
			t.Fatal("successor polluted C1")
		}
	}
}

func TestFollowingDiskCloseCancelsPrivatePressure(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "diff.diff")
	store, err := Create(path, Options{DiffID: "a", LogicalSize: 3 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err = store.Checkpoint(ctx, "C"); err != nil {
		t.Fatal(err)
	}
	view, err := store.Export(ctx, "C")
	if err != nil {
		t.Fatal(err)
	}
	cache, err := NewCache(4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	disk, err := OpenFollowingDisk(FollowingDisk{Path: path, CheckpointID: "C", DiffID: "a", Size: 3 * 4096, Upper: view}, nil, WithCheckpoint("a", ""), WithCache(cache))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = disk.WriteAt([]byte{1}, 0); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- disk.Discard(4096, 4096) }()
	if err = disk.Close(); !errors.Is(err, ErrOwnershipPending) {
		t.Fatalf("lost private writes not reported: %v", err)
	}
	select {
	case err = <-done:
		if err == nil {
			t.Fatal("unowned discard acknowledged")
		}
	case <-time.After(time.Second):
		t.Fatal("close left blocked discard")
	}
	if !store.CanResume("C") {
		t.Fatal("pending close changed predecessor")
	}
}

type stalledFollowingUpper struct {
	ExportView
	entered chan struct{}
	once    sync.Once
}

func (s *stalledFollowingUpper) ReadAt(ctx context.Context, p []byte, off uint64) (int, error) {
	s.once.Do(func() { close(s.entered) })
	<-ctx.Done()
	return 0, ctx.Err()
}
func TestFollowingUpperReadCancellationAndClose(t *testing.T) {
	for _, mode := range []string{"aligned", "partial", "partial-write", "close", "takeover"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			owner, err := LockDirectory(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer owner.Close()
			p := filepath.Join(dir, "diffs", "root.diff")
			store, err := Create(p, Options{DiffID: "root", LogicalSize: 2 * 4096})
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			if _, err = store.WriteAt(bytes.Repeat([]byte{'a'}, 4096), 0); err != nil {
				t.Fatal(err)
			}
			if err = store.Checkpoint(ctx, "C1"); err != nil {
				t.Fatal(err)
			}
			view, err := store.Export(ctx, "C1")
			if err != nil {
				t.Fatal(err)
			}
			generation := view.FrozenGeneration()
			upper := &stalledFollowingUpper{ExportView: view, entered: make(chan struct{})}
			disk, err := OpenFollowingDisk(FollowingDisk{Path: p, CheckpointID: "C1", DiffID: "root", Size: 2 * 4096, Upper: upper}, nil, WithCheckpoint("root", ""))
			if err != nil {
				t.Fatal(err)
			}
			defer disk.Close()
			request, cancel := context.WithCancel(ctx)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				var err error
				switch mode {
				case "partial":
					_, err = disk.ReadAtContext(request, make([]byte, 3), 7)
				case "partial-write":
					_, err = disk.WriteAtContext(request, []byte{1}, 7)
				default:
					_, err = disk.ReadAtContext(request, make([]byte, 4096), 0)
				}
				done <- err
			}()
			select {
			case <-upper.entered:
			case <-time.After(time.Second):
				t.Fatal("read did not enter provider")
			}
			finished := make(chan error, 1)
			switch mode {
			case "close":
				go func() { finished <- disk.Close() }()
			case "takeover":
				if err = store.Close(); err != nil {
					t.Fatal(err)
				}
				go func() { finished <- TakeoverDisks(ctx, owner, []*Disk{disk}, map[string]uint64{"root": generation}) }()
				cancel()
			default:
				cancel()
			}
			select {
			case err = <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("read cancellation: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("provider ignored cancellation")
			}
			if mode == "close" || mode == "takeover" {
				select {
				case err = <-finished:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(time.Second):
					t.Fatal("lifetime/takeover blocked by canceled read")
				}
			}
		})
	}
}
func TestTakeoverPublishesReadyAfterEveryWorkerTransition(t *testing.T) {
	for _, shared := range []bool{false, true} {
		name := "independent"
		if shared {
			name = "shared"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			owner, err := LockDirectory(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer owner.Close()
			cache, err := NewCache(8*4096, 8*4096)
			if err != nil {
				t.Fatal(err)
			}
			defer cache.Close()
			var disks []*Disk
			generations := map[string]uint64{}
			for _, id := range []string{"a", "b"} {
				p := filepath.Join(dir, "diffs", id+".diff")
				s, err := Create(p, Options{DiffID: id, LogicalSize: 4 * 4096})
				if err != nil {
					t.Fatal(err)
				}
				if err = s.Checkpoint(ctx, "C1"); err != nil {
					t.Fatal(err)
				}
				v, err := s.Export(ctx, "C1")
				if err != nil {
					t.Fatal(err)
				}
				generations[id] = v.FrozenGeneration()
				if err = s.Close(); err != nil {
					t.Fatal(err)
				}
				options := []DiskOption{WithCheckpoint(id, "")}
				if shared || id == "a" {
					options = append(options, WithCache(cache))
				}
				d, err := OpenFollowingDisk(FollowingDisk{Path: p, CheckpointID: "C1", DiffID: id, Size: 4 * 4096, Upper: v}, nil, options...)
				if err != nil {
					t.Fatal(err)
				}
				defer d.Close()
				disks = append(disks, d)
			}
			entered := make(chan struct{})
			done := make(chan error, 1)
			cache.mu.Lock()
			go func() {
				done <- TakeoverDisks(ctx, owner, disks, generations, func() error { close(entered); return nil })
			}()
			<-entered
			short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
			err = disks[1].WaitOwnership(short)
			cancel()
			cache.mu.Unlock()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("published before delayed cache transition: %v", err)
			}
			if err = <-done; err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if _, err = disks[1].WriteAt([]byte{1}, 0); err != nil {
					t.Fatal(err)
				}
				frozen, err := disks[1].FreezeCheckpoint(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if err = frozen.Abort(); err != nil {
					t.Fatal(err)
				}
				if err = disks[1].Drain(ctx); err != nil {
					t.Fatalf("late takeover wake poisoned capture: %v", err)
				}
			}
		})
	}
}
