package artifact

import (
	"context"
	"errors"
	"fmt"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"net"
	"os"
)

type LiveReconnect struct {
	Source    string
	BindingID string
	Endpoint  live.Endpoint
	File      *os.File
}

// BindingID exposes an authenticated private identity to trusted SDK callers.
// It does not confer authority to substitute a peer's authentication scope.
func (o *LiveOwner) BindingID(source string) (string, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	id := o.record.Aliases[source]
	b := o.record.Bindings[id]
	return id, b != nil && b.Scope != ""
}

type LiveReconnectGroup struct {
	Owner  *LiveOwner
	Inputs []LiveReconnect
}

func (o *LiveOwner) Reconnect(ctx context.Context, requests []LiveReconnect) error {
	return ReconnectLive(ctx, []LiveReconnectGroup{{Owner: o, Inputs: requests}})
}

// ReconnectLive validates all replacement handles as one batch, including when
// a BindDisk reuses identities from more than one receiving owner. It neither
// creates another writer nor repairs missing local evidence by redownloading.
func ReconnectLive(ctx context.Context, requests []LiveReconnectGroup) error {
	type replacement struct {
		group      *live.Group
		endpoint   live.Endpoint
		connection net.Conn
	}
	var replacements []replacement
	var files []*os.File
	var fdIndices []int
	seen := map[*live.Group]live.Endpoint{}
	owners := map[*LiveOwner]map[string]bool{}
	for _, batch := range requests {
		o := batch.Owner
		if o == nil {
			return errors.New("nil Live reconnection owner")
		}
		o.mu.Lock()
		if o.closed || o.closing || o.readOnly {
			o.mu.Unlock()
			return os.ErrClosed
		}
		if owners[o] == nil {
			owners[o] = map[string]bool{}
		}
		for _, request := range batch.Inputs {
			id := o.record.Aliases[request.Source]
			binding := o.record.Bindings[id]
			if binding == nil || binding.Scope == "" || (request.BindingID != "" && request.BindingID != id) {
				o.mu.Unlock()
				return errors.New("Live reconnect binding identity mismatch")
			}
			owners[o][id] = true
			pending := false
			for _, entry := range o.record.Entries {
				if entry.Binding == id && entry.Received == nil {
					pending = true
					break
				}
			}
			if !pending {
				continue
			}
			group := o.groups[id]
			if group == nil {
				o.mu.Unlock()
				return errors.New("Live reconnect has no original channel owner")
			}
			if group.Connected() {
				continue
			}
			if prior, ok := seen[group]; ok {
				if request.Endpoint.Network == "fd" || prior != request.Endpoint {
					o.mu.Unlock()
					return errors.New("Live aliases require one consistent replacement endpoint; independent FDs cannot merge")
				}
				continue
			}
			seen[group] = request.Endpoint
			if request.Endpoint.Network == "fd" {
				fdIndices = append(fdIndices, len(replacements))
				files = append(files, request.File)
			}
			replacements = append(replacements, replacement{group: group, endpoint: request.Endpoint})
		}
		o.mu.Unlock()
	}
	connections, err := live.AcquireFDs(files)
	if err != nil {
		return err
	}
	for i, index := range fdIndices {
		replacements[index].connection = connections[i]
	}
	defer func() {
		for _, item := range replacements {
			if item.connection != nil {
				item.connection.Close()
			}
		}
	}()
	for i := range replacements {
		item := &replacements[i]
		if item.connection == nil {
			item.connection, err = (&net.Dialer{}).DialContext(ctx, item.endpoint.Network, item.endpoint.Address)
			if err != nil {
				return err
			}
		}
		connection := item.connection
		item.connection = nil
		if err := item.group.ReplaceConnection(ctx, item.endpoint, connection); err != nil {
			return fmt.Errorf("Live replacement authentication: %w", err)
		}
	}
	for o, bindings := range owners {
		o.mu.Lock()
		if o.closed || o.closing {
			o.mu.Unlock()
			return os.ErrClosed
		}
		for key, entry := range o.entries {
			saved := o.record.Entries[key]
			if saved == nil || saved.Received != nil || !bindings[saved.Binding] {
				continue
			}
			select {
			case <-entry.done:
			default:
				continue
			}
			saved.Error = ""
			if entry.source == nil {
				ref, err := manifest.ParseRef(saved.Input)
				if err != nil {
					o.mu.Unlock()
					return err
				}
				next := &liveEntry{ready: make(chan struct{}), done: make(chan struct{}), started: true}
				o.entries[key] = next
				o.jobs.Add(1)
				go o.openEntry(key, saved.Binding, saved.Source, ref, next)
			} else {
				entry.done = make(chan struct{})
				done := entry.done
				o.jobs.Add(1)
				go func() { defer o.jobs.Done(); defer close(done); o.receiveEntry(key, entry, saved) }()
			}
		}
		o.jobs.Add(1)
		err := o.saveLocked()
		o.jobs.Done()
		o.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}
