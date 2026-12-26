// Command guest probes live Sentry state across the same lifecycle events
// that bracket the memory and disk checkpoint. It runs only in the sandbox.
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"syscall"

	"github.com/kuasar-sandbox/guest-runtime/pkg/lifecyclehook"
)

const (
	dir  = "/run/lifecycle-probe/"
	path = "/work/shared-state"
	gone = "/work/unlinked-state"
	size = 3 * 4096
)

// Distinct values on each generation and each backing prevent stale bytes
// from a previous checkpoint or a different mapping from going unnoticed.
func value(kind, id string) []byte {
	token := []byte(kind + " " + id + "\n")
	return bytes.Repeat(token, size/len(token)+1)[:size]
}

func run() error {
	anon, err := syscall.Mmap(-1, 0, size, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	if err != nil {
		return err
	}
	defer syscall.Munmap(anon)
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := file.Truncate(size); err != nil {
		return err
	}
	shared, err := syscall.Mmap(int(file.Fd()), 0, size, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return err
	}
	defer syscall.Munmap(shared)
	fd, err := os.Create(gone)
	if err != nil {
		return err
	}
	defer fd.Close()
	if err := os.Remove(gone); err != nil {
		return err
	}
	log, err := os.Create(dir + "plugin.events")
	if err != nil {
		return err
	}
	defer log.Close()

	write := func(id string) error {
		copy(anon, value("anonymous", id))
		copy(shared, value("shared", id))
		_, err := fd.WriteAt(value("unlinked", id), 0)
		return err
	}
	check := func(id string) error {
		if !bytes.Equal(anon, value("anonymous", id)) {
			return fmt.Errorf("anonymous mapping changed for %s", id)
		}
		if !bytes.Equal(shared, value("shared", id)) {
			return fmt.Errorf("shared mapping changed for %s", id)
		}
		if _, err := os.Lstat(gone); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("unlinked path returned for %s: %v", id, err)
		}
		buf := make([]byte, size)
		if _, err := fd.ReadAt(buf, 0); err != nil {
			return err
		}
		if !bytes.Equal(buf, value("unlinked", id)) {
			return fmt.Errorf("unlinked file changed for %s", id)
		}
		return nil
	}
	if err := write("cold"); err != nil {
		return err
	}
	holding := ""
	last := "cold"
	handle := func(_ context.Context, event lifecyclehook.Event) error {
		switch event.Kind {
		case lifecyclehook.Quiesce:
			if holding != "" || event.ID == "" || event.ID == last {
				return fmt.Errorf("invalid quiesce %q after %q", event.ID, last)
			}
			if err := check(last); err != nil {
				return err
			}
			// Intentionally do not msync or read the file before capture.
			if err := write(event.ID); err != nil {
				return err
			}
			holding = event.ID
		case lifecyclehook.Restore, lifecyclehook.Resume:
			if holding == "" || event.ID != holding {
				return fmt.Errorf("ending %q while holding %q", event.ID, holding)
			}
			if err := check(event.ID); err != nil {
				return err
			}
			holding, last = "", event.ID
		default:
			return fmt.Errorf("unexpected event %q", event.Kind)
		}
		_, err := fmt.Fprintln(log, event.Kind, event.ID)
		return err
	}
	sub, err := lifecyclehook.Subscribe(context.Background(), handle)
	if err != nil {
		return err
	}
	if err := os.WriteFile(dir+"plugin.ready", []byte("yes"), 0644); err != nil {
		return err
	}
	return sub.Wait()
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
