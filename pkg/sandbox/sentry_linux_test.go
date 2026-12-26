package sandbox

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/internal/executor"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/internal/gvisorstate"
)

func TestSentryRuntimePreflight(t *testing.T) {
	valid := func() RuntimeSpec {
		s := RuntimeSpec{Disks: []RuntimeDiskSpec{{Overlay: true}}}
		s.Resources.Capacity.Memory = "512MiB"
		return s
	}
	if err := validateSentryRuntime(valid()); runtime.GOARCH != "amd64" {
		if err == nil || !strings.Contains(err.Error(), "linux/amd64") {
			t.Fatalf("unsupported arch: %v", err)
		}
		return
	} else if err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*RuntimeSpec){
		"writable root":    func(s *RuntimeSpec) { s.Disks[0].Overlay = false },
		"additional disk":  func(s *RuntimeSpec) { s.Disks = append(s.Disks, RuntimeDiskSpec{}) },
		"slot":             func(s *RuntimeSpec) { s.Disks[0].Slot = true },
		"tap":              func(s *RuntimeSpec) { s.Network.TAP = "tap0" },
		"controller":       func(s *RuntimeSpec) { s.Resources.Control.Controller = "/controller" },
		"live":             func(s *RuntimeSpec) { s.LiveRefs = []string{"live://source"} },
		"kernel arguments": func(s *RuntimeSpec) { s.Cmdline = "quiet" },
		"partial startup":  func(s *RuntimeSpec) { s.Resources.Startup = &config.StartupConfig{Memory: "256MiB"} },
	} {
		s := valid()
		change(&s)
		if err := validateSentryRuntime(s); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestSentryRequiresProjectBuild(t *testing.T) {
	if runtime.GOARCH != "amd64" {
		t.Skip("Linux amd64 only")
	}
	bin := t.TempDir() + "/runsc"
	t.Setenv("SANDBOX_GVISOR_PATH", bin)
	for _, build := range []string{"upstream", "kuasar-v1-abc", "kuasar-v1-" + strings.Repeat("z", 64), "kuasar-v1-" + strings.Repeat("1", 64)} {
		if err := os.WriteFile(bin, []byte("#!/bin/sh\necho 'runsc version "+build+"'\n"), 0700); err != nil {
			t.Fatal(err)
		}
		path, hash, err := ProbeSentry(t.Context())
		if strings.HasSuffix(build, strings.Repeat("1", 64)) {
			if err != nil || path != bin || hash != strings.Repeat("1", 64) {
				t.Fatalf("valid build %s %s %v", path, hash, err)
			}
		} else if err == nil {
			t.Errorf("accepted %q", build)
		}
	}
}

func TestSentryCaptureCapabilities(t *testing.T) {
	owner, err := diffstore.LockDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	h := &SnapshotHandler{
		SandboxID:        "sid",
		EnableCheckpoint: true,
		runtime:          &Runtime{checkpointOwner: owner},
	}
	query := ctl.CaptureStateQuery{SandboxID: h.SandboxID, ForCapture: true}
	check := func(executor string, wantDisk bool) {
		t.Helper()
		state, err := h.captureState(t.Context(), query)
		if err != nil {
			t.Fatal(err)
		}
		if state.RetentionSupported == nil || !*state.RetentionSupported {
			t.Errorf("%s: expected memory checkpoint support", executor)
		}
		if state.DiskRetentionSupported == nil || *state.DiskRetentionSupported != wantDisk {
			t.Errorf("%s: expected disk-only checkpoint support=%t", executor, wantDisk)
		}
	}
	check("kvm", true)
	h.sentry = &sentryProcess{}
	check("gvisor", false)
	req := ctl.Request{Type: ctl.TypeCheckpointExportRequest, CheckpointID: "disk"}
	if _, err := h.handleExportContext(t.Context(), req, "", nil); err == nil || !strings.Contains(err.Error(), "gvisor: export is unavailable") {
		t.Fatalf("expected gvisor to reject disk-only checkpoint, got %v", err)
	}
}

func TestSentryQueueArguments(t *testing.T) {
	p := VMParams{NetMAC: "02:00:00:00:00:01", SnapCfg: &config.SandboxConfig{Network: config.NetworkConfig{IP: "192.0.2.2/24", Nexthop: "192.0.2.1", MTU: 1400}}}
	cmd := &exec.Cmd{Args: []string{"runsc", "run", "id"}}
	attachSentryQueue(cmd, p)
	if !slices.Equal(cmd.Args, []string{"runsc", "run", "--kuasar-tap-fd=3", "--kuasar-net=" + p.NetMAC, "id"}) {
		t.Fatal(cmd.Args)
	}
	p.SentryImages = &gvisorstate.Images{}
	cmd = &exec.Cmd{Args: []string{"runsc", "restore", "--image-path=/proc/self/fd/5", "id"}, ExtraFiles: make([]*os.File, 3)}
	attachSentryQueue(cmd, p)
	if !slices.Equal(cmd.Args, []string{"runsc", "restore", "--image-path=/proc/self/fd/5", "--kuasar-tap-fd=6", "--kuasar-net=192.0.2.2/24," + p.NetMAC + ",192.0.2.1,1400", "id"}) {
		t.Fatal(cmd.Args)
	}
}

func TestSentryRejectsActivationWithoutNIC(t *testing.T) {
	spec := RuntimeSpec{Executor: executor.GVisor, OnSentryNetworkReady: func(context.Context) error { t.Fatal("activated without a NIC"); return nil }}
	if _, err := StartRuntime(t.Context(), spec); err == nil || !strings.Contains(err.Error(), "activation requires") {
		t.Fatalf("missing NIC: %v", err)
	}
}

func TestSentryRetiresAfterProducerReleaseError(t *testing.T) {
	releaseErr := errors.New("producer close failed")
	done := make(chan struct{})
	close(done)
	sentry := &sentryProcess{binary: "/bin/false", dir: t.TempDir()}
	save := &checkpointMemorySave{group: &frozenCheckpointGroup{releaseErr: releaseErr}, ownershipDone: done,
		sentry: sentry, sentryCapture: &gvisorstate.Capture{}}
	r := &Runtime{state: runtimeRunning, memorySave: save, exitDone: done}
	process := &channelSignaler{sent: make(chan os.Signal, 1)}
	released := 0
	retire := frozenRetirement(r, process, nil, func() { released++ }, done, discardLogf)
	// A lost decision and failed delete must still fall back to killing the
	// process, reaping it, releasing the mutation gate and reporting all errors.
	for range 2 {
		if err := retire(); !errors.Is(err, releaseErr) || sentry.deleteErr == nil || !errors.Is(err, sentry.deleteErr) {
			t.Fatalf("retirement error: %v", err)
		}
	}
	if released != 1 || len(process.sent) != 1 || <-process.sent != os.Kill {
		t.Fatalf("release=%d, expected exactly one kill", released)
	}
}
