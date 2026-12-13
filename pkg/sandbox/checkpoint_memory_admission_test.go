package sandbox

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/resctl"
)

// Exercise the actual socket admission adapter and handler against the same
// pending receipt used by direct SDK capture. The CH preflight is the first
// observable capture action; none of these cases needs a running VMM.
func TestCheckpointMemorySocketAdmission(t *testing.T) {
	directory := t.TempDir()
	current := &artifact.CurrentRun{SandboxID: "sid", InstanceID: "instance", RunID: "run"}
	permit := &ctl.HostRetirementPermit{Version: ctl.HostRetirementVersion, SandboxID: "sid", InstanceID: "instance", RunID: "run", CheckpointID: "next", OperationID: "operation"}
	wrongPermit := *permit
	wrongPermit.RunID = "other-run"

	// Without a positive retained-memory capability echo, dynamic controllers
	// must preserve synchronous capture. Construct the real reservation adapter
	// instead of replacing the eligibility predicate with a test hook.
	cfg := &config.SandboxConfig{Resources: config.ResourcesConfig{
		Capacity:    config.CapacityConfig{CPU: 1, Memory: "1GiB"},
		Allocatable: config.AllocatableConfig{CPU: 1, Memory: "512MiB"},
		Control:     config.ControlConfig{CgroupPath: t.TempDir()},
	}}
	cfg.ApplyDefaults()
	hooks, err := resctl.NewControllerHooks(resctl.ControllerHookOptions{
		SocketPath: filepath.Join(t.TempDir(), "old-controller.sock"), SandboxID: "sid",
	}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { hooks.Release("test") })
	if !hooks.Enabled() || hooks.SupportsClientInstances() {
		t.Fatal("fixture must require a controller without retained-memory capability")
	}

	for _, mode := range []string{ctl.SnapshotModeLocal, ctl.SnapshotModeBundle} {
		for _, tc := range []struct {
			name          string
			current       *artifact.CurrentRun
			permit        *ctl.HostRetirementPermit
			hooks         *resctl.ControllerHooks
			code, message string
			captures      int64
			wait          bool
		}{
			{name: "standalone-retained", message: "process is not started", captures: 1},
			{name: "managed-retained", current: current, permit: permit, code: ctl.CaptureRejectedCode, message: "process is not started", captures: 1},
			{name: "managed-without-permit", current: current, message: "retirement permit"},
			{name: "managed-without-permit-default-wait", current: current, message: "retirement permit", wait: true},
			{name: "unsupported-controller", current: current, permit: permit, hooks: hooks, code: ctl.CaptureRejectedCode, message: "holder capability"},
			{name: "unsupported-controller-default-wait", current: current, permit: permit, hooks: hooks, code: ctl.CaptureRejectedCode, message: "holder capability", wait: true},
			{name: "wrong-permit", current: current, permit: &wrongPermit, code: ctl.CaptureRejectedCode, message: "identity mismatch"},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				var captures atomic.Int64
				h := &SnapshotHandler{EnableCheckpoint: true, CheckpointMode: mode, CurrentRun: tc.current,
					CheckpointDir: directory, runtime: &Runtime{hooks: tc.hooks},
					CHProcess: func() processSignaler { captures.Add(1); return nil },
				}
				req := ctl.Request{Type: ctl.TypeCheckpointSnapshotRequest, CheckpointID: "next",
					HostRetirement: tc.permit, NoWaitForPreviousMemorySave: !tc.wait}
				_, directErr := h.Handle(req)
				if directErr == nil || !strings.Contains(directErr.Error(), tc.message) || captures.Load() != tc.captures {
					t.Fatalf("direct: captures=%d err=%v", captures.Load(), directErr)
				}
				captures.Store(0)
				resp := snapshotAdmissionSocketRequest(t, h, req)
				if resp.Type != ctl.TypeError || resp.Code != tc.code || resp.Msg != directErr.Error() || captures.Load() != tc.captures {
					t.Fatalf("socket: captures=%d response=%+v; direct=%v", captures.Load(), resp, directErr)
				}
				if err := h.capture.begin(); err != nil {
					t.Fatalf("admission poisoned capture gate: %v", err)
				}
				h.capture.finish(false)
			})
		}
	}
}

func snapshotAdmissionSocketRequest(t *testing.T, h *SnapshotHandler, req ctl.Request) ctl.Response {
	t.Helper()
	// Keep AF_UNIX paths independent of the descriptive subtest names.
	directory, err := os.MkdirTemp("", "capture-admit-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(directory)
	life, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &ctl.Server{Path: filepath.Join(directory, "ctl.sock"),
		SnapshotAdmissionHandler: h.snapshotAdmission(life), SnapshotRejected: h.rejectedCheckpoint, SnapshotHandler: h.Handle}
	if err := s.Listen(); err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- s.Serve(life) }()
	defer func() {
		s.Stop()
		select {
		case err := <-served:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(2 * time.Second):
			t.Error("ctl server did not stop")
		}
	}()
	c, err := net.Dial("unix", s.Path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := ctl.WriteMessage(c, req); err != nil {
		t.Fatal(err)
	}
	var resp ctl.Response
	if err := ctl.ReadMessage(c, &resp); err != nil {
		t.Fatal(err)
	}
	return resp
}

// Use the production socket adapter and handler: an ownership wait must still
// belong to admission, so a disconnected CLI cannot capture after takeover.
func TestCheckpointOwnershipSocketAdmissionCancellation(t *testing.T) {
	for _, cancelBackend := range []bool{false, true} {
		name := "client-disconnect"
		if cancelBackend {
			name = "backend-stop"
		}
		t.Run(name, func(t *testing.T) {
			directory, err := os.MkdirTemp("", "owner-admit-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(directory)
			life, cancel := context.WithCancel(context.Background())
			defer cancel()
			ready, entered := make(chan struct{}), make(chan struct{}, 2)
			waitCancelled := make(chan error, 2)
			release := sync.OnceFunc(func() { close(ready) })
			defer release()
			var captures, rejections atomic.Int64
			h := &SnapshotHandler{Context: life, EnableCheckpoint: true, CheckpointMode: ctl.SnapshotModeLocal,
				CheckpointDir: directory, runtime: &Runtime{},
				CHProcess: func() processSignaler { captures.Add(1); return nil },
				Disks: []SnapDiskRef{{WaitOwnership: func(ctx context.Context) error {
					entered <- struct{}{}
					select {
					case <-ctx.Done():
						waitCancelled <- ctx.Err()
						return ctx.Err()
					case <-ready:
						return nil
					}
				}}},
			}
			s := &ctl.Server{Path: filepath.Join(directory, "ctl.sock"),
				SnapshotAdmissionHandler: h.snapshotAdmission(life), SnapshotHandler: h.Handle,
				SnapshotRejected: func(req ctl.Request) { rejections.Add(1); h.rejectedCheckpoint(req) },
			}
			if err := s.Listen(); err != nil {
				t.Fatal(err)
			}
			served := make(chan error, 1)
			go func() { served <- s.Serve(life) }()
			defer func() {
				release()
				s.Stop()
				select {
				case err := <-served:
					if err != nil {
						t.Error(err)
					}
				case <-time.After(2 * time.Second):
					t.Error("ctl server retained the ownership wait")
				}
				if captures.Load() != 0 {
					t.Errorf("cancelled request entered capture after takeover: %d", captures.Load())
				}
			}()
			c, err := net.Dial("unix", s.Path)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if err := ctl.WriteMessage(c, ctl.Request{Type: ctl.TypeCheckpointSnapshotRequest, CheckpointID: "next"}); err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("ownership wait did not start")
			}
			if captures.Load() != 0 {
				t.Fatal("capture started before disk ownership")
			}
			if cancelBackend {
				cancel()
			} else {
				c.Close()
			}
			select {
			case err := <-waitCancelled:
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("disconnected request continued waiting for disk ownership")
			}
			release()
			s.Stop()
			select {
			case <-s.ResponsesDone():
			case <-time.After(2 * time.Second):
				t.Fatal("cancelled capture response did not finish")
			}
			if rejections.Load() != 1 {
				t.Fatalf("admission rejection count = %d", rejections.Load())
			}
			if err := h.capture.begin(); err != nil {
				t.Fatalf("cancelled admission changed the capture gate: %v", err)
			}
			h.capture.finish(false)
		})
	}
}
