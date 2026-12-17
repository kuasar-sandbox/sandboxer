package sandbox

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

// Commit/startup and Runtime cleanup share ownership of the only frozen FD.
// Exercise the barrier under race instrumentation with real child processes.
func TestRaceCommittedMemoryRetriesHolderBeforeCleanup(t *testing.T) {
	for _, failure := range []string{"launch", "child-exit"} {
		t.Run(failure, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			directory := t.TempDir()
			executable := filepath.Join(t.TempDir(), "holder")
			if err := os.Symlink(testHolderBinary, executable); err != nil {
				t.Fatal(err)
			}
			m, err := memory.Create("retry-start", 4096)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			copy(m.Bytes(), bytes.Repeat([]byte{0x6b}, 4096))
			retry := make(chan struct{})
			var once sync.Once
			opts := RunOptions{EnableCheckpoint: true, CheckpointMode: ctl.SnapshotModeLocal, SandboxID: "sid", checkpointDir: directory,
				runtime: &Runtime{spec: RuntimeSpec{HolderExecutable: executable}},
				memoryLogf: func(format string, args ...any) {
					if strings.Contains(format, "retry holder startup") {
						once.Do(func() { close(retry) })
					}
				},
			}
			save, err := prepareCheckpointMemorySave(ctx, ctl.Request{CheckpointID: "retry"}, opts, m, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer save.abort()
			sink := snapshot.NewFileSink(opts.checkpointDir, opts.SandboxID, opts.LocalCodec, opts.LocalRequired, opts.memoryLogf)
			defer sink.Close()
			cfg, err := snapshot.MarshalConfig(&snapshot.Config{Version: 1, SandboxRef: "manifest://" + strings.Repeat("a", 64)})
			if err != nil {
				t.Fatal(err)
			}
			capture := save.capture(opts, nil, false)
			source, _, err := capture.Build(ctx, sink, []byte("{}"), []byte("{}"), cfg, &memory.CaptureView{Size: 4096, Materialized: []byte{1}, Dirty: []byte{1}, Released: []byte{0}})
			if err != nil {
				t.Fatal(err)
			}
			ref, _, err := sink.AbsorbSnapshot(ctx, source)
			if err != nil {
				t.Fatal(err)
			}
			// Leave only the launcher's frozen FD, then make the actual launch fail.
			if err = m.Close(); err != nil {
				t.Fatal(err)
			}
			if err = os.Remove(executable); err != nil {
				t.Fatal(err)
			}
			if failure == "child-exit" {
				if err = os.WriteFile(executable, []byte("#!/bin/sh\nexit 1\n"), 0700); err != nil {
					t.Fatal(err)
				}
			}
			restore := func() {
				_ = os.Remove(executable)
				if err := os.Symlink(testHolderBinary, executable); err != nil {
					t.Error(err)
				}
			}
			defer restore()
			committed := make(chan error, 1)
			go func() {
				committed <- capture.Commit(&snapshot.Outputs{SnapshotRef: ref, SandboxRef: "manifest://" + strings.Repeat("a", 64)})
			}()
			select {
			case <-retry:
			case err := <-committed:
				t.Fatalf("committed source abandoned on startup failure: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			cleaned := make(chan error, 1)
			go func() { cleaned <- opts.runtime.cleanupResources() }()
			// Even an independent shutdown cannot release the retained source/account.
			select {
			case err := <-cleaned:
				t.Fatalf("cleanup passed incomplete Holder ownership: %v", err)
			case <-time.After(30 * time.Millisecond):
			}
			var b [1]byte
			if _, err := save.file.ReadAt(b[:], 0); err != nil || b[0] != 0x6b {
				t.Fatalf("lost sole frozen source: %v %x", err, b)
			}
			restore()
			select {
			case err := <-committed:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case err := <-cleaned:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err := opts.runtime.WaitMemorySave(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := save.file.ReadAt(b[:], 0); !errors.Is(err, os.ErrClosed) {
				t.Fatalf("launcher FD still open after handoff: %v", err)
			}
			open := func(ctx context.Context, raw string) (fetch.Stream, error) {
				ref, err := manifest.ParseRef(raw)
				if err != nil {
					return nil, err
				}
				return artifact.OpenFile(ctx, filepath.Join(directory, ref.Path), ref, nil, nil, nil, nil, false)
			}
			storage, err := artifact.NewProcessStorageWithLocalAccess(nil, nil, nil, false)
			if err != nil {
				t.Fatal(err)
			}
			defer storage.Close()
			readerOptions := memorycheckpoint.OpenOptions{
				Directory: directory, OpenFile: open, Local: storage.MemoryCheckpointLocal(directory, save.descriptor),
			}
			checkReadable := func() {
				t.Helper()
				backing, err := memorycheckpoint.OpenObject(ctx, save.descriptor, readerOptions)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := backing.Close(); err != nil {
						t.Error(err)
					}
				}()
				var got [1]byte
				if _, err := backing.Reader.ReadAt(got[:], 0); err != nil || got[0] != 0x6b {
					t.Fatalf("unreadable committed object after cleanup: %v %x", err, got)
				}
			}
			checkReadable()
			select {
			case <-save.process.Done():
				if err := save.process.ExitError(); err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			// The Holder has exited; this read must reopen the completed local version.
			checkReadable()
		})
	}
}
