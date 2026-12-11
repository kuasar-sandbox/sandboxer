package sandbox

import (
	"context"
	"errors"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestPreviousHolderDoesNotBlockNewCapture(t *testing.T) {
	directory := t.TempDir()
	store, err := holder.NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	id, _ := resource.NewClientID()
	if err = store.Create(holder.Record{Version: holder.Version, ID: id, Owner: id, Origin: holder.Origin{Kind: "memfd", Ref: id}, Metadata: &holder.Metadata{Role: "memory", Entry: "memory", Size: 4096, PayloadSize: 4096}, Error: "source unavailable"}); err != nil {
		t.Fatal(err)
	}
	h := &SnapshotHandler{SandboxID: "sid", CheckpointDir: directory, EnableCheckpoint: true, runtime: &Runtime{}, CHProcess: func() processSignaler { return nil }}
	for _, noWait := range []bool{false, true} {
		_, err := h.handleContext(context.Background(), ctl.Request{Type: ctl.TypeCheckpointSnapshotRequest, CheckpointID: "next", NoWaitForPreviousMemorySave: noWait}, "", nil)
		if err == nil || !strings.Contains(err.Error(), "process is not started") {
			t.Fatalf("previous source blocked independent runtime: %v", err)
		}
	}
	state, err := h.captureState(context.Background(), ctl.CaptureStateQuery{SandboxID: "sid", ForCapture: true})
	if err != nil || state.Pending || state.RetentionSupported == nil || !*state.RetentionSupported {
		t.Fatalf("admission: %+v %v", state, err)
	}
	state, err = h.captureState(context.Background(), ctl.CaptureStateQuery{SandboxID: "sid"})
	if err != nil || !state.Pending {
		t.Fatalf("pending content disappeared: %+v %v", state, err)
	}
}
func TestRuntimeFrozenCaptureLeavesOperationBeforeRetirement(t *testing.T) {
	for _, failed := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "committed-error"}[failed], func(t *testing.T) {
			r := &Runtime{state: runtimeRunning}
			called := false
			captureErr := errors.New("committed publication error")
			r.snapshot = func(context.Context, ctl.Request) (ctl.Response, error) {
				var err error
				if failed {
					err = captureErr
				}
				return ctl.Response{BeforeWrite: func() error {
					done := make(chan struct{})
					go func() { r.opsWG.Wait(); close(done) }()
					select {
					case <-done:
						called = true
						return nil
					case <-time.After(time.Second):
						return errors.New("capture retained its own exit barrier")
					}
				}}, err
			}
			response, err := r.CheckpointCreate(context.Background(), CheckpointCreateRequest{ID: "next", Snapshot: true})
			if !called || response.BeforeWrite != nil || failed != errors.Is(err, captureErr) || !failed && err != nil {
				t.Fatalf("retirement called=%v response=%+v err=%v", called, response, err)
			}
		})
	}
}

func TestFrozenRetirementStopsBackendsBeforeCHExit(t *testing.T) {
	process := &channelSignaler{sent: make(chan os.Signal, 1)}
	exited, stopped, released := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go destroyFrozenMemory(process, nil, func() { close(released) }, exited, func() { close(stopped) }, discardLogf)
	select {
	case sig := <-process.sent:
		if sig != syscall.SIGKILL {
			t.Fatalf("unexpected signal: %v", sig)
		}
	case <-time.After(time.Second):
		t.Fatal("frozen CH not killed")
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("backend cancellation waited for CH exit")
	}
	select {
	case <-released:
		t.Fatal("memory mutation barrier released before CH exited")
	default:
	}
	close(exited)
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("retirement did not finish")
	}
}

func TestFrozenRetirementPreservesSystemdPhysicalExit(t *testing.T) {
	r := &Runtime{state: runtimeRunning, environmentActive: true, exitDone: make(chan struct{})}
	exited := make(chan struct{})
	released := make(chan struct{})
	process := &channelSignaler{sent: make(chan os.Signal, 1)}
	result := make(chan error, 1)
	go func() {
		result <- frozenRetirement(r, process, nil, func() { close(released) }, exited, discardLogf)()
	}()
	select {
	case sig := <-process.sent:
		if sig != syscall.SIGKILL {
			t.Errorf("unexpected frozen retirement signal: %v", sig)
		}
	case <-time.After(time.Second):
		t.Fatal("frozen retirement did not start")
	}
	r.mu.Lock()
	exitErr := r.environmentExitErrorLocked()
	r.mu.Unlock()
	close(exited)
	close(r.exitDone)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	<-released
	if exitErr != nil {
		t.Fatalf("frozen retirement lost systemd physical-exit classification: %v", exitErr)
	}
}
