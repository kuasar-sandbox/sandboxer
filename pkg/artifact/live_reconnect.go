package artifact

import (
	"context"
	"errors"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"os"
	"path/filepath"
)

type LiveReconnect struct {
	Source, BindingID string
	Endpoint          live.Endpoint
	File              *os.File
}
type LiveReconnectGroup struct {
	Owner  *LiveOwner
	Inputs []LiveReconnect
}

func (o *LiveOwner) BindingID(source string) (string, bool) {
	if err := o.refresh(); err != nil {
		return "", false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	id := o.record.Aliases[source]
	binding := o.record.Bindings[id]
	return id, binding != nil && binding.Scope != ""
}
func (o *LiveOwner) Reconnect(ctx context.Context, requests []LiveReconnect) error {
	return ReconnectLive(ctx, []LiveReconnectGroup{{Owner: o, Inputs: requests}})
}

// A replacement capability starts a new fixed batch only after the prior
// writer has ended. Live sources cannot be dynamically replaced in a holder.
func ReconnectLive(ctx context.Context, groups []LiveReconnectGroup) error {
	for _, group := range groups {
		o := group.Owner
		if o == nil {
			return errors.New("nil Live launcher")
		}
		if err := o.refresh(); err != nil {
			return err
		}
		for _, request := range group.Inputs {
			o.mu.Lock()
			id := o.record.Aliases[request.Source]
			var refs []string
			for _, e := range o.record.Entries {
				if e.Binding == id && !e.Released && e.Received == nil {
					ref, err := manifest.ParseRef(e.Input)
					if err != nil {
						o.mu.Unlock()
						return err
					}
					// Keep routing through the trusted binding when its dial address
					// changes. Public aliases still assert their original endpoint.
					ref.Source = "b" + id
					refs = append(refs, ref.String())
				}
			}
			o.mu.Unlock()
			if id == "" || request.BindingID != "" && request.BindingID != id {
				return errors.New("Live replacement binding changed")
			}
			if len(refs) == 0 {
				continue
			}
			store, err := holder.NewStore(filepath.Dir(o.directory))
			if err != nil {
				return err
			}
			for _, raw := range refs {
				ref, err := manifest.ParseRef(raw)
				if err != nil {
					return err
				}
				r, err := store.Read(liveObjectKey(id, ref))
				if err != nil {
					return err
				}
				if r.Provider != nil && r.Provider.Peer != nil {
					alive, err := r.Provider.Peer.Alive()
					if err != nil {
						return err
					}
					if alive {
						return holder.ErrInUse
					}
				}
			}
			if err := o.launch(ctx, live.Input{Source: "b" + id, Endpoint: request.Endpoint}, refs, map[int]*os.File{request.Endpoint.FD: request.File}); err != nil {
				return err
			}
		}
	}
	return nil
}
