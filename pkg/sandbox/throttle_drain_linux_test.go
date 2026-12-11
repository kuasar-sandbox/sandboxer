package sandbox

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

func TestThrottleDrainRechecksProgress(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		group, blocked, attempted bool
		readyAt, wantWakes        int
	}{
		{"no-cgroup", false, true, true, 0, 0},
		{"historical", true, false, false, 1, 0},
		{"uncertain", true, false, false, 3, 0},
		{"passive", true, true, false, 3, 1},
		{"wake", true, true, true, 2, 1},
		{"still-sleeping", true, true, true, 4, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var group *os.File
			if tc.group {
				group = os.Stdin
			}
			scans, wakes := 0, 0
			d := &throttleDrain{
				probe: func() (bool, bool) { scans++; return scans >= tc.readyAt, tc.blocked },
				wake:  func(context.Context, *os.File) (bool, error) { wakes++; return tc.attempted, nil },
			}
			attempt := &captureAttempt{outcome: ctl.RuntimeRecovered}
			opts := RunOptions{throttle: d, captureAttempt: attempt}
			if err := opts.drainBeforeCapture(t.Context(), group, nil, nil, nil, t.Logf); err != nil {
				t.Fatal(err)
			}
			if wakes != tc.wantWakes || scans != tc.readyAt || attempt.outcome != ctl.RuntimeRecovered {
				t.Fatalf("scans=%d wakes=%d outcome=%s", scans, wakes, attempt.outcome)
			}
		})
	}
}

func TestThrottleDrainOneBudget(t *testing.T) {
	deadline := time.Now().Add(40 * time.Millisecond)
	wakes := 0
	d := &throttleDrain{
		probe: func() (bool, bool) { return false, true },
		wake: func(ctx context.Context, _ *os.File) (bool, error) {
			wakes++
			if when, ok := ctx.Deadline(); !ok || !when.Equal(deadline) {
				t.Fatal("wake does not share drain deadline")
			}
			<-ctx.Done()
			return true, nil
		},
	}
	if err := d.wait(t.Context(), os.Stdin, nil, deadline, t.Logf); err != nil {
		t.Fatal(err)
	}
	if wakes != 1 || time.Until(deadline) > 0 || time.Since(deadline) > time.Second {
		t.Fatalf("wakes=%d overrun=%v", wakes, time.Since(deadline))
	}
}

func TestThrottleDrainExitWinsCancellation(t *testing.T) {
	for _, scenario := range []string{"cancel", "simultaneous", "during-probe"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			exited := make(chan struct{})
			if scenario == "simultaneous" {
				close(exited)
			}
			if scenario != "during-probe" {
				cancel()
			}
			d := &throttleDrain{probe: func() (bool, bool) { close(exited); return true, false }}
			o := RunOptions{throttle: d}
			err := o.drainBeforeCapture(ctx, os.Stdin, exited, nil, nil, t.Logf)
			if scenario == "cancel" {
				if !errors.Is(err, context.Canceled) || isTerminalCaptureError(err) {
					t.Fatal(err)
				}
			} else if !isTerminalCaptureError(err) || !errors.Is(err, errThrottleCHExited) {
				t.Fatal(err)
			}
		})
	}
}

func failingThrottleWake() *throttleDrain {
	return &throttleDrain{
		probe: func() (bool, bool) { return false, true },
		wake:  func(context.Context, *os.File) (bool, error) { return true, errors.New("unconfirmed thaw") },
	}
}

func TestThrottleDrainFailedThawFencesCapture(t *testing.T) {
	gate := &captureGate{}
	if err := gate.beginCapture("one"); err != nil {
		t.Fatal(err)
	}
	attempt := &captureAttempt{outcome: ctl.RuntimeUnchanged}
	r := &Runtime{state: runtimeRunning}
	opts := RunOptions{runtime: r, throttle: failingThrottleWake(), captureAttempt: attempt}
	f := NewForwarder("", discardLogf)
	proc := &channelSignaler{sent: make(chan os.Signal, 2)}
	exited := make(chan struct{})
	result := make(chan error, 1)
	go func() { result <- opts.drainBeforeCapture(t.Context(), os.Stdin, exited, proc, f, discardLogf) }()
	select {
	case sig := <-proc.sent:
		if sig != syscall.SIGKILL || f.ExecAllowed() || r.state != runtimeClosing {
			t.Errorf("signal=%v exec=%t state=%v", sig, f.ExecAllowed(), r.state)
		}
	case <-time.After(time.Second):
		t.Error("missing SIGKILL")
	}
	select {
	case <-result:
		t.Fatal("returned before CH exit")
	default:
	}
	close(exited)
	err := <-result
	gate.finishCapture(*attempt, true, ctl.Response{}, err)
	if !isTerminalCaptureError(err) || errors.Is(err, ctl.ErrCaptureRejected) || attempt.outcome != ctl.RuntimeUnknown || gate.beginCapture("two") == nil {
		t.Fatalf("outcome=%s err=%v", attempt.outcome, err)
	}
}

func TestThrottleDrainFailedThawSkipsShutdownAPI(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "memory.high"), []byte("max"), 0600); err != nil {
		t.Fatal(err)
	}
	sock, requests := serveLifecycleCH(t, dir, func(string) int { return http.StatusNoContent })
	done := make(chan error, 1)
	sigs := make(chan os.Signal, 1)
	proc := &channelSignaler{sent: make(chan os.Signal, 2)}
	result := make(chan error, 1)
	go func() {
		result <- waitForCHWithSignalEscalation(done, sigs, proc, 1, sock, dir, time.Second, 5*time.Second, discardLogf, chShutdownOptions{throttle: failingThrottleWake()})
	}()
	sigs <- syscall.SIGTERM
	select {
	case sig := <-proc.sent:
		if sig != syscall.SIGKILL {
			t.Errorf("unexpected signal %v", sig)
		}
	case <-time.After(time.Second):
		t.Error("failed thaw did not force shutdown")
	}
	done <- nil
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if got := requests(); len(got) != 0 {
		t.Fatalf("unexpected shutdown requests: %v", got)
	}
}
