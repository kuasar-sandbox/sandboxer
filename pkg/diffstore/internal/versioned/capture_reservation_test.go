package versioned

import (
	"bytes"
	"errors"
	"testing"

	"golang.org/x/sys/unix"
)

func TestCaptureCheckpointRetriesOnlyRolledBackSpaceReservation(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		name := "plain"
		var key *[32]byte
		if encrypted {
			name = "encrypted"
			key = &[32]byte{7}
		}
		t.Run(name, func(t *testing.T) {
			s, _ := newTestStore(t, 16, key)
			stopTestGC(s)
			putPages(t, s, []uint64{0}, 1)
			if err := s.Checkpoint(ctx, "old"); err != nil {
				t.Fatal(err)
			}
			old, err := s.Export(ctx, "old")
			if err != nil {
				t.Fatal(err)
			}
			defer old.Close()
			putPages(t, s, []uint64{1}, 2)
			s.beforeIO = func(stage string) error {
				if stage == "reserve" {
					return unix.ENOSPC
				}
				return nil
			}
			for range 3 {
				err = s.CheckpointForCapture(ctx, "new")
				if !IsSpacePressure(err) || s.Err() != nil {
					t.Fatalf("safe reservation poisoned writer: %v / %v", err, s.Err())
				}
				p := make([]byte, PageSize)
				if _, err = s.ReadAt(p, 0); err != nil || !bytes.Equal(p, pageFor(0, 1)) {
					t.Fatalf("inherited input unreadable: %v", err)
				}
				if _, err = s.Export(ctx, "new"); !errors.Is(err, ErrNotExist) {
					t.Fatalf("failed name visible: %v", err)
				}
			}
			s.beforeIO = nil
			if err = s.CheckpointForCapture(ctx, "new"); err != nil {
				t.Fatal(err)
			}
			v, err := s.Export(ctx, "new")
			if err != nil {
				t.Fatal(err)
			}
			defer v.Close()
			checkView(t, v, map[uint64][]byte{0: pageFor(0, 1), 1: pageFor(1, 2)})
			checkView(t, old, map[uint64][]byte{0: pageFor(0, 1)})
		})
	}
	for _, stage := range []string{"rollback-punch", "redo-commit"} {
		t.Run(stage, func(t *testing.T) {
			s, _ := newTestStore(t, 16, nil)
			stopTestGC(s)
			putPages(t, s, []uint64{0}, 1)
			fired := false
			s.beforeIO = func(at string) error {
				if stage == "rollback-punch" && at == "reserve" {
					return unix.ENOSPC
				}
				if at == stage {
					fired = true
					return unix.EIO
				}
				return nil
			}
			err := s.CheckpointForCapture(ctx, "uncertain")
			if !fired {
				t.Fatalf("fault stage %s not reached: %v", stage, err)
			}
			if IsSpacePressure(err) || !errors.Is(s.Err(), unix.EIO) {
				t.Fatalf("uncertain mutation became retryable: %v / %v", err, s.Err())
			}
			s.beforeIO = nil
		})
	}
}
