package resctl

import (
	"context"
	"errors"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

func (h *ControllerHooks) ClientID() string {
	if h == nil {
		return ""
	}
	return h.opts.ClientID
}

func (h *ControllerHooks) ControllerSocket() string {
	if h == nil {
		return ""
	}
	return h.opts.SocketPath
}

func (h *ControllerHooks) CaptureScope() error {
	if h == nil || !h.Enabled() {
		return nil
	}
	if !h.SupportsClientInstances() {
		return errors.New("controller lacks instance accounting")
	}
	_, err := resource.RuntimeCleanupScope(h.controllerCgroupPath)
	return err
}

func (h *ControllerHooks) SupportsClientInstances() bool {
	if h == nil || !h.Enabled() {
		return true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.instanceSupported
}

// FreezeBudget serializes with the last budget RPC and prevents subsequent
// growth/shrink requests. The returned revision is the coordinator's confirmed
// balance; neither a memfd length nor a local balloon target is used for Split.
func (h *ControllerHooks) FreezeBudget(ctx context.Context) (uint64, error) {
	if h == nil || !h.Enabled() {
		return 0, nil
	}
	if err := h.CaptureScope(); err != nil {
		return 0, err
	}
	h.sessionMu.Lock()
	defer h.sessionMu.Unlock()
	if !h.SupportsClientInstances() {
		return 0, errors.New("controller lacks instance accounting")
	}
	a, err := h.accountForFreezeLocked(ctx)
	if err != nil {
		return 0, err
	}
	if a.Phase != resource.PhaseActive {
		return 0, errors.New("runtime is no longer active")
	}
	h.mu.Lock()
	h.budgetFrozen = true
	h.mu.Unlock()
	return a.Revision, nil
}

// A controller restart can leave a stale stream until the next heartbeat.
// Reconnect and repeat the read-only account query once, before freezing the
// budget. Never replay a controller rejection or a mutating split here.
func (h *ControllerHooks) accountForFreezeLocked(ctx context.Context) (*resource.ClientAccount, error) {
	for attempt := 0; ; attempt++ {
		if !h.localState().connected || !h.client.Connected() {
			if err := h.restoreSessionLocked(ctx); err != nil {
				h.markDisconnectedLocked(err)
				return nil, err
			}
		}
		account, err := h.client.InstanceAccount(ctx)
		if err == nil || h.client.Connected() {
			return account, err
		}
		h.markDisconnectedLocked(err)
		if attempt != 0 || !resource.IsTransportError(err) {
			return nil, err
		}
	}
}

func (h *ControllerHooks) AbortBudgetFreeze() {
	if h == nil {
		return
	}
	h.sessionMu.Lock()
	defer h.sessionMu.Unlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.instancePhase == resource.PhaseActive {
		h.budgetFrozen = false
	}
}

func (h *ControllerHooks) SplitMemory(ctx context.Context, holder string, revision uint64) error {
	if h == nil || !h.Enabled() {
		return nil
	}
	h.sessionMu.Lock()
	defer h.sessionMu.Unlock()
	h.mu.Lock()
	frozen := h.budgetFrozen
	h.mu.Unlock()
	if !frozen {
		return errors.New("budget must be frozen before SplitMemory")
	}
	if !h.client.Connected() {
		if err := h.restoreSessionLocked(ctx); err != nil {
			return err
		}
	}
	_, err := h.client.SplitMemoryContext(ctx, holder, revision)
	if err != nil {
		return err
	}
	h.mu.Lock()
	h.instancePhase = resource.PhaseRetiring
	h.mu.Unlock()
	return nil
}
