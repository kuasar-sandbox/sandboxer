package sandbox

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

func TestCheckpointModeRejectedBeforeStartup(t *testing.T) {
	for _, tc := range []struct {
		enabled bool
		mode    string
	}{
		{false, "local"}, {false, "bundle"}, {true, "unknown"},
	} {
		// Neither call has boot inputs. Mode validation must precede startup.
		_, err := Run(context.Background(), RunOptions{EnableCheckpoint: tc.enabled, CheckpointMode: tc.mode})
		if err == nil || !strings.Contains(err.Error(), "checkpoint mode") {
			t.Fatalf("Run: %v", err)
		}
		_, err = StartRuntime(context.Background(), RuntimeSpec{EnableCheckpoint: tc.enabled, CheckpointMode: tc.mode})
		if err == nil || !strings.Contains(err.Error(), "checkpoint mode") {
			t.Fatalf("StartRuntime: %v", err)
		}
	}
}

func TestCheckpointModeOverrideRejectedBeforeCapture(t *testing.T) {
	for _, mode := range []string{"local", "bundle", "invalid"} {
		for _, memory := range []bool{false, true} {
			r := &Runtime{state: runtimeRunning}
			capture := func(context.Context, ctl.Request) (ctl.Response, error) {
				t.Fatal("override reached capture")
				return ctl.Response{}, nil
			}
			r.snapshot, r.export = capture, capture
			_, err := r.CheckpointCreate(context.Background(), CheckpointCreateRequest{ID: "cp", Snapshot: memory, Mode: mode})
			if err == nil || !strings.Contains(err.Error(), "does not accept mode") {
				t.Fatalf("SDK memory=%v mode=%s: %v", memory, mode, err)
			}
			h := &SnapshotHandler{EnableCheckpoint: true, CheckpointMode: "bundle", runtime: r,
				CHProcess: func() processSignaler { t.Fatal("override reached VM"); return nil }}
			typ := ctl.TypeCheckpointExportRequest
			if memory {
				typ = ctl.TypeCheckpointSnapshotRequest
			}
			_, err = h.Handle(ctl.Request{Type: typ, CheckpointID: "cp", Mode: mode})
			if err == nil || !strings.Contains(err.Error(), "does not accept mode") {
				t.Fatalf("handler: %v", err)
			}
		}
	}
}

func TestCheckpointCapacityUsesFinalCapacity(t *testing.T) {
	for _, test := range []struct {
		capacity      string
		enabled, fail bool
	}{
		{"31GiB", true, false}, {"32GiB", true, false}, {"33GiB", true, true}, {"33GiB", false, false},
	} {
		t.Run(fmt.Sprintf("%s/%t", test.capacity, test.enabled), func(t *testing.T) {
			cfg := &config.SandboxConfig{Resources: config.ResourcesConfig{Capacity: config.CapacityConfig{CPU: 1, Memory: test.capacity}}}
			err := ValidateCheckpointCapacity(cfg, test.enabled)
			if (err != nil) != test.fail {
				t.Fatalf("capacity %s: %v", test.capacity, err)
			}
			if !test.fail {
				return
			}
			_, err = Run(context.Background(), RunOptions{Cfg: cfg, EnableCheckpoint: true})
			if err == nil || !strings.Contains(err.Error(), "32 GiB") {
				t.Fatalf("Run reached boot: %v", err)
			}
			_, err = StartRuntime(context.Background(), RuntimeSpec{EnableCheckpoint: true, Resources: cfg.Resources})
			if err == nil || !strings.Contains(err.Error(), "32 GiB") {
				t.Fatalf("SDK reached boot: %v", err)
			}
		})
	}
}

func TestCaptureModeIndependentOfLegacyLivePolicy(t *testing.T) {
	for _, legacy := range []string{"", "local", "bundle"} {
		opts := RunOptions{EnableCheckpoint: true, CheckpointMode: legacy}
		for _, kind := range []string{ctl.TypeCheckpointSnapshotRequest, ctl.TypeCheckpointExportRequest} {
			mode, err := captureMode(ctl.Request{Type: kind, CheckpointID: "managed"}, opts)
			if err != nil || mode != ctl.SnapshotModeLocal {
				t.Fatalf("%s checkpoint, legacy %q: %q %v", kind, legacy, mode, err)
			}
		}
		for _, kind := range []string{ctl.TypeSnapshotRequest, ctl.TypeExportRequest} {
			mode, err := captureMode(ctl.Request{Type: kind, Mode: ctl.SnapshotModeBundle}, opts)
			if err != nil || mode != ctl.SnapshotModeBundle {
				t.Fatalf("ordinary %s, legacy %q: %q %v", kind, legacy, mode, err)
			}
		}
	}
}

// A restored SDK runtime must use the explicit executable even when there
// is no sandbox-ctl in PATH. Exercise the actual detached save in the caller.
func restoredCheckpointRuntime(t *testing.T, mode string) *Runtime {
	t.Helper()
	t.Setenv("PATH", t.TempDir())
	r := &Runtime{}
	params := VMParams{EnableCheckpoint: true, CheckpointMode: mode, HolderExecutable: checkpointHandoffBinary(t, mode)}
	r.spec.restoreDisks(&params, nil)
	return r
}

// Check the new handoff argv, then simulate an already-running old launcher
// adding its legacy option before exec of the newly installed Holder.
func checkpointHandoffBinary(t *testing.T, legacy string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "sandbox-ctl")
	if err := os.Symlink(testHolderBinary, path+".real"); err != nil {
		t.Fatal(err)
	}
	script := "#!/bin/sh\nfor arg do case \"$arg\" in --mode|--checkpoint-mode|--mode=*|--checkpoint-mode=*) exit 2;; esac; done\n"
	script += "exec \"$0.real\" \"$@\""
	if legacy != "" {
		script += " --checkpoint-mode " + legacy
	}
	if err := os.WriteFile(path, []byte(script+"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	return path
}
