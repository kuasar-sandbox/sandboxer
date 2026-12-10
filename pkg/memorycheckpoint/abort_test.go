package memorycheckpoint

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func blockAbortMetadata(t *testing.T, directory string) (string, func()) {
	t.Helper()
	metadata, hidden := filepath.Join(directory, "memory"), filepath.Join(directory, "memory-hidden")
	if err := os.Rename(metadata, hidden); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metadata, nil, 0600); err != nil {
		t.Fatal(err)
	}
	restore := sync.OnceFunc(func() {
		if err := os.Remove(metadata); err != nil {
			t.Error(err)
		}
		if err := os.Rename(hidden, metadata); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(restore)
	return hidden, restore
}

func assertAbortLocksHeld(t *testing.T, directory, lockPath string) {
	t.Helper()
	if exclusive, err := ExclusiveDirectory(directory); err == nil {
		exclusive.Close()
		t.Fatal("unknown abort released its directory pin")
	} else if !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatal(err)
	}
	f, err := os.OpenFile(lockPath, os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("unknown abort released its stable record lock: %v", err)
	}
}

func TestAbortRecordRetainsMetadataOwnershipUntilPublication(t *testing.T) {
	directory := t.TempDir()
	record := testRecord(t, directory)
	pin, err := PinDirectory(directory)
	if err != nil {
		t.Fatal(err)
	}
	lockPath, _ := preparationLockPath(directory, record.Read().CheckpointID)
	hidden, restore := blockAbortMetadata(t, directory)
	var completions atomic.Int32
	done := make(chan struct{})
	complete := func() error {
		completions.Add(1)
		err := pin.Close()
		close(done)
		return err
	}
	for i := 0; i < 2; i++ {
		if err := AbortRecord(record, complete, t.Logf); err == nil {
			t.Fatal("blocked metadata abort reported success")
		}
	}
	if record.Read().Aborted || completions.Load() != 0 {
		t.Fatal("failed abort fabricated completion")
	}
	assertAbortLocksHeld(t, directory, filepath.Join(hidden, filepath.Base(lockPath)))
	restore()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("metadata abort did not finish after storage recovered")
	}
	_ = AbortRecord(record, complete, t.Logf)
	if completions.Load() != 1 {
		t.Fatalf("repeated abort repeated cleanup: count=%d", completions.Load())
	}
	current, err := ReadCurrent(directory)
	if err != nil || !current.Aborted {
		t.Fatalf("abort publication=%+v %v", current, err)
	}
	exclusive, err := ExclusiveDirectory(directory)
	if err != nil {
		t.Fatalf("finished abort retained directory pin: %v", err)
	}
	exclusive.Close()
}
