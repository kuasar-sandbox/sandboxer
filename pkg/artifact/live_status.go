package artifact

import (
	"context"
	"errors"
	"os"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
)

// LiveReadiness describes only the exact requested inventory. A healthy
// upstream writer can satisfy reads without being localized.
type LiveReadiness struct {
	Localized   bool `json:"localized"`
	NeedsSource bool `json:"needsSource"`
}

// LiveCheckpointStatus verifies local commits and writer release. It never
// opens a network source. Callers must also match their own instance epoch.
func (s *ProcessStorage) LiveCheckpointStatus(ctx context.Context, directory, owner string, refs []string) (LiveReadiness, error) {
	var unknown LiveReadiness
	if len(refs) == 0 || owner == "" {
		return unknown, holder.ErrProtocol
	}
	o, err := s.OpenLiveCheckpoint(ctx, directory)
	if errors.Is(err, os.ErrNotExist) {
		return LiveReadiness{NeedsSource: true}, nil
	}
	if err != nil {
		return unknown, err
	}
	defer o.Close()
	if o.record.Owner != owner || o.record.Version != 2 {
		return unknown, holder.ErrConflict
	}
	store, err := holder.NewStore(directory)
	if err != nil {
		return unknown, err
	}
	status := LiveReadiness{Localized: true}
	bindings := map[string]bool{}
	for _, raw := range refs {
		if err := ctx.Err(); err != nil {
			return unknown, err
		}
		ref, err := manifest.ParseRef(raw)
		if err != nil || ref.Scheme != manifest.RefSchemeLive {
			return unknown, holder.ErrProtocol
		}
		binding := o.record.Bindings[o.record.Aliases[ref.Source]]
		if binding == nil {
			status.Localized = false
			status.NeedsSource = true
			continue
		}
		bindings[binding.ID] = true
		r, err := store.Read(liveObjectKey(binding.ID, ref))
		if errors.Is(err, os.ErrNotExist) {
			status.Localized = false
			status.NeedsSource = true
			continue
		}
		if err != nil {
			return unknown, err
		}
		if r.Origin.Kind != "live" || r.Origin.Binding != binding.ID || r.Origin.Ref != ref.Service().String() || r.Origin.Scope != "" && r.Origin.Scope != binding.Scope || r.Deleted || r.Deleting {
			return unknown, holder.ErrConflict
		}
		if !r.Complete {
			status.Localized = false
			alive := false
			if r.Provider != nil && r.Provider.Peer != nil {
				alive, err = r.Provider.Peer.Alive()
				if err != nil {
					return unknown, err
				}
			}
			if !alive {
				status.NeedsSource = true
			}
			continue
		}
		if binding.Scope == "" || r.Origin.Scope != binding.Scope || r.Provider == nil || r.Provider.Peer != nil || r.Provider.Ref != r.LocalRef {
			return unknown, holder.ErrConflict
		}
		local, err := s.HolderLocal(directory)(ctx, r)
		if err != nil {
			return unknown, err
		}
		if err = local.Close(); err != nil {
			return unknown, err
		}
	}
	for id := range bindings {
		idle, err := store.LiveSourceIdle(id)
		if err != nil {
			return unknown, err
		}
		if !idle {
			status.Localized = false
		}
	}
	return status, nil
}
