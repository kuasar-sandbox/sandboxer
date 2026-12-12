package sandbox

import (
	"context"

	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/guestlink"
	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
)

// captureAttempt is private to one handler invocation. Its result is published
// under captureGate.mu only after the handler's deferred cleanup has run.
type captureAttempt struct {
	outcome string
}

func (a *captureAttempt) recovered() {
	if a != nil {
		a.outcome = ctl.RuntimeRecovered
	}
}

// Only a rejection known to have completed before capture dispatch may supply
// this proof. A missing record or a busy/terminal gate is never equivalent.
func (h *SnapshotHandler) rejectedCheckpoint(req ctl.Request) {
	if req.CheckpointID == "" || h.CurrentRun == nil {
		return
	}
	if p := req.HostRetirement; p != nil && (p.Validate() != nil ||
		p.SandboxID != h.SandboxID || p.InstanceID != h.CurrentRun.InstanceID ||
		p.RunID != h.CurrentRun.RunID || p.CheckpointID != req.CheckpointID) {
		return
	}
	g := &h.capture
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.active && !g.terminal && g.checkpointID != req.CheckpointID {
		g.checkpointID = req.CheckpointID
		g.runtimeOutcome = ctl.RuntimeUnchanged
	}
}

func (g *captureGate) beginCapture(id string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.beginLocked(); err != nil {
		// A maintenance operation can outlive its caller. This request has
		// not dispatched capture, so retain its exact rejection for later
		// reconciliation once maintenance leaves the gate. Never overwrite
		// an active capture or reuse proof for its possibly committed ID.
		if g.active && !g.activeCapture && !g.terminal && id != "" && g.checkpointID != id {
			g.checkpointID = id
			g.runtimeOutcome = ctl.RuntimeUnchanged
		}
		return err
	}
	g.activeCapture = true
	g.checkpointID = id
	g.runtimeOutcome = ctl.RuntimeRecovering
	return nil
}

func (g *captureGate) finishCapture(a captureAttempt, resume bool, resp ctl.Response, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	terminal := resp.AfterWrite != nil || resp.BeforeWrite != nil || (err == nil && !resume) || isTerminalCaptureError(err)
	g.runtimeOutcome = a.outcome
	g.finishLocked(terminal)
}

// The gate's decision and current Runtime state are sampled together. Check
// the actual CH exit signal as well as Runtime.state, since reaping can precede
// stopForExit. This path neither opens the checkpoint directory nor waits on
// the active handler or an earlier generation's Holder.
func (h *SnapshotHandler) checkpointRuntimeOutcome(id string) string {
	r := h.runtime
	if r == nil || h.CurrentRun == nil || h.CurrentRun.SandboxID != h.SandboxID {
		return ctl.RuntimeUnknown
	}
	// Keep the lock order used by Runtime.beginShutdown.
	r.mu.Lock()
	defer r.mu.Unlock()
	g := &h.capture
	g.mu.Lock()
	defer g.mu.Unlock()
	if id == "" || g.checkpointID != id {
		return ctl.RuntimeUnknown
	}
	// A fatal I/O error cancels the backend context before killing CH.
	// Fatal pings also initiate teardown before the wait/reap path runs.
	if g.terminal || g.fatalPing || (h.Context != nil && h.Context.Err() != nil) {
		return ctl.RuntimeTerminating
	}
	select {
	case <-r.reaped:
		return ctl.RuntimeTerminating
	default:
	}
	if r.state == runtimeClosing || r.state == runtimeClosed || r.physicalRetirement ||
		r.shutdown != nil || r.environmentExit != nil || r.memorySave != nil ||
		(r.lifeCtx != nil && r.lifeCtx.Err() != nil) {
		return ctl.RuntimeTerminating
	}
	if r.state != runtimeRunning || r.environmentProtocolError != nil {
		return ctl.RuntimeUnknown
	}
	if g.active {
		if g.runtimeOutcome == ctl.RuntimeRecovering {
			return ctl.RuntimeRecovering
		}
		if !g.activeCapture && g.runtimeOutcome == ctl.RuntimeUnchanged {
			// This exact attempt was rejected before capture dispatch. Wait for
			// maintenance, then recheck health before reporting it unchanged.
			// An unknown outcome would let reconciliation expire and stop it.
			return ctl.RuntimeRecovering
		}
		// A different operation, e.g. a slot mutation, is using the gate.
		return ctl.RuntimeUnknown
	}
	if h.Forwarder != nil && !h.Forwarder.ExecAllowed() {
		return ctl.RuntimeUnknown
	}
	return g.runtimeOutcome
}

// quiesceForCapture applies the same transport barrier to disk and memory
// captures. Before dispatch the original MUX and admitted sessions still
// belong to the live VM. After dispatch even a lost response requires recovery.
func (a *captureAttempt) quiesceForCapture(ctx context.Context, client *guestlink.HostClient, skipDropCaches bool, forwarder *Forwarder) (result proto.DropCachesResult, recoveryRequired bool, err error) {
	result, err = guestlink.SendQuiesceContext(ctx, client, skipDropCaches)
	if guestlink.QuiesceNotSent(err) {
		return result, false, err
	}
	if a != nil {
		a.outcome = ctl.RuntimeUnknown
	}
	if forwarder != nil {
		if err != nil {
			forwarder.AbortAndDrain()
		} else {
			forwarder.Drain()
		}
	}
	return result, true, err
}
