package sandbox

import (
	"context"
	"fmt"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"strings"
	"testing"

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
