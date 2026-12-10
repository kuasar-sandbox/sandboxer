package memorycheckpoint

import (
	"errors"
	"golang.org/x/sys/unix"
	"os"
	"testing"
)

func TestExistingDirectoryPinDoesNotCreateProtocol(t *testing.T) {
	directory := t.TempDir()
	if pin, err := PinExistingDirectory(directory); !errors.Is(err, os.ErrNotExist) {
		if pin != nil {
			pin.Close()
		}
		t.Fatalf("missing protocol accepted: %v", err)
	}
	pin, err := PinDirectory(directory)
	if err != nil {
		t.Fatal(err)
	}
	pin.Close()
	borrowed, err := PinExistingDirectory(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer borrowed.Close()
	if exclusive, err := ExclusiveDirectory(directory); !errors.Is(err, unix.EWOULDBLOCK) {
		if exclusive != nil {
			exclusive.Close()
		}
		t.Fatalf("GC ignored existing pin: %v", err)
	}
}
