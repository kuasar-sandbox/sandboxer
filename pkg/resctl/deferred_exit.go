package resctl

// SupportsDeferredVMMExit requires instance accounting and the logical execution
// retirement boundary; neither implies that physical VMM cleanup has ended.
func (h *ControllerHooks) SupportsDeferredVMMExit() bool {
	if h == nil || !h.Enabled() {
		return true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.instanceSupported && h.deferredVMMSupported
}
