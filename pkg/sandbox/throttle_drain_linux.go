package sandbox

import (
	"context"
	"errors"
	"fmt"
	"os"
	"syscall"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
)

// Linux caps a single memory.high delay at two seconds. Lifting the limit
// stops new local penalties but cannot wake an existing sleeper. An ancestor
// can cause a delay even with memory.high=max and no local high events.
const memoryHighThrottleDrain = 2100 * time.Millisecond

type throttleDrain struct {
	probe func() (ready, throttled bool)
	wake  func(context.Context, *os.File) (bool, error)
}

func newThrottleDrain(pid int, inherited bool) *throttleDrain {
	// Capture identity before Wait can reap the child. Missing procfs
	// evidence keeps the conservative timeout and disables freezer writes.
	start, _ := memorycheckpoint.ProcessStartTime(pid)
	d := &throttleDrain{probe: func() (bool, bool) { return probeThrottle(pid, start) }}
	if inherited && start != 0 {
		d.wake = func(ctx context.Context, group *os.File) (bool, error) {
			return wakeThrottledVMM(ctx, group, pid, start)
		}
	}
	return d
}

var errThrottleCHExited = errors.New("Cloud Hypervisor exited while draining memory.high throttles")

// wait shares one deadline across observations, a possible wake and passive
// fallback. The caller holds the same cgroup directory lock throughout.
func (d *throttleDrain) wait(ctx context.Context, group *os.File, exited <-chan struct{}, deadline time.Time, logf func(string, ...any)) error {
	if d == nil || group == nil {
		return nil
	}
	wake := d.wake
	for delay := time.Millisecond; ; delay = min(delay*2, 32*time.Millisecond) {
		select {
		case <-exited:
			return errThrottleCHExited
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if time.Until(deadline) <= 0 {
			return nil
		}
		ready, blocked := d.probe()
		if ready {
			return nil
		}
		if blocked && wake != nil && time.Until(deadline) > 0 {
			wakeCtx, cancel := context.WithDeadline(ctx, deadline)
			attempted, err := wake(wakeCtx, group)
			cancel()
			wake = nil
			if err != nil {
				return &terminalCaptureError{err: err}
			}
			if attempted {
				logf("memory.high: requested VMM wake, checking thread progress")
				continue
			}
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil
		}
		timer := time.NewTimer(min(delay, remaining))
		select {
		case <-exited:
			timer.Stop()
			return errThrottleCHExited
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (o RunOptions) drainBeforeCapture(ctx context.Context, group *os.File, exited <-chan struct{}, proc processSignaler, forwarder *Forwarder, logf func(string, ...any)) error {
	err := o.throttle.wait(ctx, group, exited, time.Now().Add(memoryHighThrottleDrain), logf)
	// The reaper closes exited before cancelling the backend. Both may
	// be ready together, including when the final sample reports progress.
	select {
	case <-exited:
		if !errors.Is(err, errThrottleCHExited) {
			err = errors.Join(err, errThrottleCHExited)
		}
	default:
		if !isTerminalCaptureError(err) {
			if err != nil {
				return err
			}
			return ctx.Err()
		}
	}
	// An unconfirmed thaw cannot be rolled back to a running VM. Fence new
	// work before signalling the original child, even for --resume captures.
	if o.captureAttempt != nil {
		o.captureAttempt.outcome = ctl.RuntimeUnknown
	}
	if o.runtime != nil {
		o.runtime.markExiting()
	}
	if forwarder != nil {
		forwarder.Pause()
	}
	if !errors.Is(err, errThrottleCHExited) {
		logf("memory.high: %v, terminating CH", err)
		if proc != nil {
			if killErr := proc.Signal(syscall.SIGKILL); killErr != nil && !errors.Is(killErr, os.ErrProcessDone) {
				err = errors.Join(err, fmt.Errorf("kill CH: %w", killErr))
			}
		}
		timer := time.NewTimer(chShutdownGrace)
		defer timer.Stop()
		select {
		case <-exited:
		case <-timer.C:
			err = errors.Join(err, errors.New("CH exit not confirmed after failed thaw"))
		}
	}
	return &terminalCaptureError{err: err}
}
