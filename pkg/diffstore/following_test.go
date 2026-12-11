package diffstore

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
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
