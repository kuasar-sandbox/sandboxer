package artifact

import (
	"sort"
)

type LiveReceiveStatus struct {
	Source, Binding, Ref, Phase, LastError string
	Bytes                                  uint64
	QueuedAt, StartedAt, CompletedAt       int64
	Attempts                               int
}

// Status projects authoritative object facts; it does not advance progress.
func (o *LiveOwner) Status() []LiveReceiveStatus {
	if err := o.refresh(); err != nil {
		return []LiveReceiveStatus{{Phase: "error", LastError: err.Error()}}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []LiveReceiveStatus
	for _, e := range o.record.Entries {
		phase := "receiving"
		if e.Received != nil {
			phase = "complete"
		}
		if e.Error != "" {
			phase = "error"
		}
		if e.Released {
			phase = "deleted"
		}
		out = append(out, LiveReceiveStatus{Source: e.Source, Binding: e.Binding, Ref: e.Input, Phase: phase, LastError: e.Error})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Ref < out[j].Ref })
	return out
}
