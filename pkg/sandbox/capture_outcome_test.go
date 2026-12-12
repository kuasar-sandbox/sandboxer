package sandbox

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

func checkRuntimeOutcome(t *testing.T, h *SnapshotHandler, id, want string) {
	t.Helper()
	q := ctl.CaptureStateQuery{SandboxID: "sid", InstanceID: "instance", RunID: "run", CheckpointID: id}
	s, err := h.captureState(context.Background(), q)
	if err != nil || s.SandboxID != q.SandboxID || s.InstanceID != q.InstanceID || s.RunID != q.RunID ||
		s.CheckpointID != id || s.RuntimeOutcome != want || s.Pending || s.RetentionSupported != nil {
		t.Fatalf("query %+v: state=%+v err=%v, want %s", q, s, err, want)
	}
}

func runtimeOutcomeHandler() *SnapshotHandler {
	return &SnapshotHandler{
		SandboxID: "sid", CurrentRun: &artifact.CurrentRun{SandboxID: "sid", InstanceID: "instance", RunID: "run"},
		runtime: &Runtime{state: runtimeRunning}, Forwarder: NewForwarder("", discardLogf),
	}
}

func TestCheckpointRuntimeOutcome(t *testing.T) {
	h := runtimeOutcomeHandler()
	// Historical record scans would fail with ENOTDIR. The outcome query
	// must be independent of storage availability and older generations.
	h.CheckpointDir = filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(h.CheckpointDir, nil, 0600); err != nil {
		t.Fatal(err)
	}
	checkRuntimeOutcome(t, h, "one", ctl.RuntimeUnknown)
	if err := h.capture.beginCapture("one"); err != nil {
		t.Fatal(err)
	}
	h.Forwarder.Pause()
	a := captureAttempt{outcome: ctl.RuntimeUnknown}
	a.recovered()
	h.rejectedCheckpoint(ctl.Request{CheckpointID: "busy"})
	checkRuntimeOutcome(t, h, "busy", ctl.RuntimeUnknown)
	checkRuntimeOutcome(t, h, "one", ctl.RuntimeRecovering)
	h.Forwarder.Resume()
	checkRuntimeOutcome(t, h, "one", ctl.RuntimeRecovering)
	h.capture.finishCapture(a, false, ctl.Response{}, io.EOF)
	checkRuntimeOutcome(t, h, "one", ctl.RuntimeRecovered)
	if err := h.capture.begin(); err != nil {
		t.Fatal(err)
	}
	checkRuntimeOutcome(t, h, "one", ctl.RuntimeUnknown)
	h.capture.finish(false)
	checkRuntimeOutcome(t, h, "one", ctl.RuntimeRecovered)
	if _, err := h.captureState(context.Background(), ctl.CaptureStateQuery{SandboxID: "sid", InstanceID: "instance", RunID: "other", CheckpointID: "one"}); err == nil {
		t.Fatal("matched another run")
	}
	if err := h.capture.beginCapture("two"); err != nil {
		t.Fatal(err)
	}
	checkRuntimeOutcome(t, h, "one", ctl.RuntimeUnknown)
	h.capture.finishCapture(captureAttempt{outcome: ctl.RuntimeUnknown}, false, ctl.Response{BeforeWrite: func() error { return nil }}, io.EOF)
	h.rejectedCheckpoint(ctl.Request{CheckpointID: "three"})
	checkRuntimeOutcome(t, h, "two", ctl.RuntimeTerminating)
	checkRuntimeOutcome(t, h, "three", ctl.RuntimeUnknown)
}

func TestCheckpointRuntimeExiting(t *testing.T) {
	for _, event := range []string{"closing", "closed", "reaped", "retiring", "fatal-io", "fatal-ping", "cancelled"} {
		t.Run(event, func(t *testing.T) {
			h := runtimeOutcomeHandler()
			h.rejectedCheckpoint(ctl.Request{CheckpointID: "cp"})
			checkRuntimeOutcome(t, h, "cp", ctl.RuntimeUnchanged)
			h.Forwarder.Pause()
			checkRuntimeOutcome(t, h, "cp", ctl.RuntimeUnknown)
			h.Forwarder.Resume()
			r := h.runtime
			switch event {
			case "closing":
				r.state = runtimeClosing
			case "closed":
				r.state = runtimeClosed
			case "reaped":
				ch := make(chan struct{})
				r.reaped = ch
				close(ch)
			case "retiring":
				r.physicalRetirement = true
			case "fatal-io":
				backend, cancel := context.WithCancelCause(context.Background())
				h.Context = backend
				cancel(io.ErrUnexpectedEOF)
			case "fatal-ping":
				h.capture.fatalPing = true
			case "cancelled":
				ctx, cancel := context.WithCancel(context.Background())
				r.lifeCtx = ctx
				cancel()
			}
			checkRuntimeOutcome(t, h, "cp", ctl.RuntimeTerminating)
		})
	}
}

func TestCheckpointRuntimeAdmissionRejected(t *testing.T) {
	for _, socket := range []bool{true, false} {
		h := runtimeOutcomeHandler()
		permit := &ctl.HostRetirementPermit{Version: ctl.HostRetirementVersion, SandboxID: "sid", InstanceID: "instance", RunID: "run", CheckpointID: "next", OperationID: "next"}
		req := ctl.Request{Type: ctl.TypeCheckpointSnapshotRequest, CheckpointID: "next", HostRetirement: permit}
		if socket {
			if resp := snapshotAdmissionSocketRequest(t, h, req); resp.Type != ctl.TypeError {
				t.Fatalf("expected retention rejection: %+v", resp)
			}
		} else if _, err := h.Handle(req); err == nil {
			t.Fatal("expected retention rejection")
		}
		checkRuntimeOutcome(t, h, "next", ctl.RuntimeUnchanged)
		permit.RunID, permit.CheckpointID, req.CheckpointID = "other", "other", "other"
		h.rejectedCheckpoint(req)
		checkRuntimeOutcome(t, h, "other", ctl.RuntimeUnknown)
		checkRuntimeOutcome(t, h, "next", ctl.RuntimeUnchanged)
	}
}

// Both requests need Runtime.mu and captureGate.mu. Keep capture active so
// every shutdown must check the gate without ever launching a shutdown.
func TestCheckpointRuntimeQueryDuringShutdown(t *testing.T) {
	h := runtimeOutcomeHandler()
	if err := h.capture.beginCapture("cp"); err != nil {
		t.Fatal(err)
	}
	r := h.runtime
	r.diskSnapshot = h
	r.environmentActive = true
	r.shutdownGuest = func(context.Context) error { return nil }

	start := make(chan struct{})
	done := make(chan struct{}, 2)
	go func() {
		defer func() { done <- struct{}{} }()
		<-start
		for i := 0; i < 1000; i++ {
			if err := r.beginShutdown(time.Time{}); !errors.Is(err, ctl.ErrShutdownUnavailable) {
				t.Errorf("shutdown during capture: %v", err)
				return
			}
		}
	}()
	go func() {
		defer func() { done <- struct{}{} }()
		<-start
		for i := 0; i < 1000; i++ {
			if outcome := h.checkpointRuntimeOutcome("cp"); outcome != ctl.RuntimeRecovering {
				t.Errorf("query during capture: %s", outcome)
				return
			}
		}
	}()
	close(start)
	for i := 0; i < 2; i++ {
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("shutdown and capture query blocked each other")
		}
	}
}

func TestCheckpointRejectedByMaintenanceCanReconcile(t *testing.T) {
	h := runtimeOutcomeHandler()
	h.EnableCheckpoint, h.CheckpointMode = true, ctl.SnapshotModeLocal
	h.CheckpointDir = t.TempDir()
	req := ctl.Request{Type: ctl.TypeCheckpointSnapshotRequest, CheckpointID: "next", HostRetirement: &ctl.HostRetirementPermit{Version: ctl.HostRetirementVersion, SandboxID: "sid", InstanceID: "instance", RunID: "run", CheckpointID: "next", OperationID: "next"}}
	if err := h.capture.begin(); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Handle(req); !errors.Is(err, ctl.ErrCaptureRejected) {
		t.Fatalf("capture during maintenance: %v", err)
	}
	checkRuntimeOutcome(t, h, "next", ctl.RuntimeRecovering)
	checkRuntimeOutcome(t, h, "other", ctl.RuntimeUnknown)
	h.capture.fatalPing = true
	checkRuntimeOutcome(t, h, "next", ctl.RuntimeTerminating)
	h.capture.fatalPing = false
	h.capture.finish(false)
	checkRuntimeOutcome(t, h, "next", ctl.RuntimeUnchanged)
}

// The caller can time out while the server still owns the maintenance gate.
// Exercise the production source fence and ctl handlers, without a VM.
func TestCheckpointMaintenanceRejectionAfterClientTimeout(t *testing.T) {
	h := runtimeOutcomeHandler()
	h.EnableCheckpoint, h.CheckpointMode = true, ctl.SnapshotModeLocal
	h.CheckpointDir = t.TempDir()
	life, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.Context = life
	guard, err := artifact.LockCheckpointSources(life, h.CheckpointDir)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	directory, err := os.MkdirTemp("", "maintenance-outcome-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(directory)
	deleted := make(chan error, 1)
	server := &ctl.Server{Path: filepath.Join(directory, "ctl.sock"),
		SnapshotAdmissionHandler: h.snapshotAdmission(life), SnapshotRejected: h.rejectedCheckpoint, SnapshotHandler: h.Handle,
		CaptureStateHandler: h.captureState,
		CheckpointDeleteHandler: func(req ctl.Request) error {
			err := h.deleteCheckpoints(life, req.CheckpointRefs, req.CheckpointSources)
			deleted <- err
			return err
		},
	}
	if err := server.Listen(); err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(life) }()
	defer func() {
		cancel()
		server.Stop()
		select {
		case err := <-served:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(2 * time.Second):
			t.Error("ctl server did not stop")
		}
	}()
	client, deadline := context.WithTimeout(life, time.Second)
	defer deadline()
	clientDone := make(chan error, 1)
	go func() {
		clientDone <- ctl.DeleteCheckpoints(client, server.Path, "owner", []ctl.CheckpointRef{{DiffID: "retired", ID: "old"}}, ctl.CheckpointSources{Retain: []ctl.CheckpointSource{}})
	}()
	until := time.Now().Add(2 * time.Second)
	for {
		h.capture.mu.Lock()
		active := h.capture.active
		h.capture.mu.Unlock()
		if active {
			break
		}
		if time.Now().After(until) {
			t.Fatal("maintenance did not enter gate")
		}
		time.Sleep(time.Millisecond)
	}
	// The socket deadline can fire before the context timer publishes Err.
	// Check the operation's translated timeout, not timer callback ordering.
	if err := <-clientDone; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("maintenance client did not time out: %v", err)
	}
	select {
	case err := <-deleted:
		t.Fatalf("server stopped waiting on source fence: %v", err)
	default:
	}
	req := ctl.Request{Type: ctl.TypeCheckpointSnapshotRequest, CheckpointID: "next", HostRetirement: &ctl.HostRetirementPermit{Version: ctl.HostRetirementVersion, SandboxID: "sid", InstanceID: "instance", RunID: "run", CheckpointID: "next", OperationID: "next"}}
	if resp := snapshotAdmissionSocketRequest(t, h, req); resp.Type != ctl.TypeError || resp.Code != ctl.CaptureRejectedCode {
		t.Fatalf("capture was not rejected before dispatch: %+v", resp)
	}
	query := func(id, want string) {
		t.Helper()
		q := ctl.CaptureStateQuery{SandboxID: "sid", InstanceID: "instance", RunID: "run", CheckpointID: id}
		ctx, cancel := context.WithTimeout(life, time.Second)
		defer cancel()
		state, err := ctl.ReadCaptureState(ctx, server.Path, q)
		if err != nil || state.RuntimeOutcome != want {
			t.Fatalf("outcome for %s: %+v %v; want %s", id, state, err, want)
		}
	}
	for i := 0; i < 3; i++ {
		query("next", ctl.RuntimeRecovering)
		query("other", ctl.RuntimeUnknown)
	}
	if err := guard.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-deleted:
		// The synthetic disk has no maintenance owner. Its post-fence validation
		// error must still release the gate without changing this rejected attempt.
		if err == nil {
			t.Fatal("missing synthetic disk unexpectedly deleted")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("maintenance did not release after source fence")
	}
	query("next", ctl.RuntimeUnchanged)
}
