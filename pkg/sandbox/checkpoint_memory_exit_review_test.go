package sandbox

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

type exitedHolderController struct {
	source, socket string
	result         error
	targets        []string
}

func (*exitedHolderController) Enabled() bool                 { return true }
func (*exitedHolderController) AbortBudgetFreeze()            {}
func (c *exitedHolderController) ClientID() string            { return c.source }
func (c *exitedHolderController) ControllerSocket() string    { return c.socket }
func (*exitedHolderController) SupportsDeferredVMMExit() bool { return false }
func (c *exitedHolderController) SplitMemory(_ context.Context, target string, revision uint64) error {
	c.targets = append(c.targets, target)
	if revision != 7 {
		return errors.New("wrong frozen revision")
	}
	return c.result
}

// This test controls the coordinator outcome while exercising real child exit,
// the sole retained memfd, content claims and ordinary localization. The
// coordinator's actual wire/ledger retry is covered in nodectl's process test.
func TestExitedManagedHolderResolvesSplitBeforeReplacement(t *testing.T) {
	for _, outcome := range []string{"committed", "not-committed", "not-registered"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			directory := t.TempDir()
			m, err := memory.Create("exited-holder", 4096)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			data := bytes.Repeat([]byte{0x3c}, 4096)
			copy(m.Bytes(), data)
			opts := RunOptions{EnableCheckpoint: true, CheckpointMode: ctl.SnapshotModeLocal, SandboxID: "exited-holder",
				checkpointDir: directory, runtime: &Runtime{spec: RuntimeSpec{HolderExecutable: testHolderBinary}}}
			save, err := prepareCheckpointMemorySave(ctx, ctl.Request{CheckpointID: "exited-holder"}, opts, m, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer save.file.Close()
			defer save.releasePreparation()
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
			sourceID, _ := resource.NewClientID()
			controller := &exitedHolderController{source: sourceID, socket: filepath.Join(t.TempDir(), "ctl.sock"),
				result: &resource.TransportError{Err: errors.New("lost Split response")}}
			save.hooks, save.revision = controller, 7
			if err = memorycheckpoint.CommitManagedObject(directory, save.holderID, save.descriptor, save.file, ref,
				"manifest://"+strings.Repeat("a", 64), sourceID, controller.socket); err != nil {
				t.Fatal(err)
			}
			save.committed.Store(true)
			if err = m.Close(); err != nil {
				t.Fatal(err)
			}
			deadPath := filepath.Join(t.TempDir(), "exited-holder")
			if err = os.WriteFile(deadPath, []byte("#!/bin/sh\nexit 1\n"), 0700); err != nil {
				t.Fatal(err)
			}
			dead, err := holder.Start(holder.Launch{Executable: deadPath, Files: []*os.File{save.file}})
			if err != nil {
				t.Fatal(err)
			}
			_ = dead.WaitExit(ctx)
			select {
			case <-dead.Done():
			default:
				t.Fatal("fixture child still alive")
			}
			save.process = dead
			oldID := save.holderID
			// No process may be launched while the old Split outcome is unknown.
			save.executable = filepath.Join(t.TempDir(), "must-not-launch")
			if err = save.start(opts); !resource.IsTransportError(err) {
				t.Fatalf("uncertain outcome: %v", err)
			}
			if save.process != dead || save.holderID != oldID {
				t.Fatal("uncertain Split changed replay identity")
			}
			var b [1]byte
			if _, err = save.file.ReadAt(b[:], 0); err != nil || b[0] != data[0] {
				t.Fatalf("uncertain Split lost source: %v", err)
			}
			if outcome != "committed" {
				reason := "split_not_committed"
				if outcome == "not-registered" {
					reason = "holder_pending"
				}
				controller.result = &resource.ControllerError{Reason: reason, Message: "no committed split"}
				save.executable = deadPath
				if err = save.start(opts); err == nil {
					t.Fatal("replacement fixture should exit before ready")
				}
				if save.holderID == oldID || save.process == dead || save.process == nil {
					t.Fatal("replacement reused old process identity")
				}
				_ = save.process.WaitExit(ctx)
				if _, err = save.file.ReadAt(b[:], 0); err != nil {
					t.Fatalf("failed replacement lost source: %v", err)
				}
			} else {
				controller.result = nil
				if err = save.start(opts); err != nil {
					t.Fatalf("committed handoff recovery: %v", err)
				}
				if save.holderID != oldID || save.process != dead {
					t.Fatal("committed Split launched a second resource owner")
				}
				if _, err = save.file.ReadAt(b[:], 0); !errors.Is(err, os.ErrClosed) {
					t.Fatalf("source not closed after completion: %v", err)
				}
				open := func(ctx context.Context, raw string) (fetch.Stream, error) {
					ref, err := manifest.ParseRef(raw)
					if err != nil {
						return nil, err
					}
					return artifact.OpenFile(ctx, filepath.Join(directory, ref.Path), ref, nil, nil, nil, nil, false)
				}
				backing, err := memorycheckpoint.OpenObject(ctx, save.descriptor, memorycheckpoint.OpenOptions{Directory: directory, OpenFile: open})
				if err != nil {
					t.Fatal(err)
				}
				defer backing.Close()
				restored := make([]byte, len(data))
				if n, err := backing.Reader.ReadAt(restored, 0); err != nil || n != len(data) || !bytes.Equal(restored, data) {
					t.Fatalf("recovered memory: n=%d err=%v", n, err)
				}
			}
			if len(controller.targets) != 2 || controller.targets[0] != oldID || controller.targets[1] != oldID {
				t.Fatalf("duplicated or redirected Split: %v", controller.targets)
			}
		})
	}
}
