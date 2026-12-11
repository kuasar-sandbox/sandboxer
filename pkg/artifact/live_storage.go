package artifact

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
)

// WithLiveOwner borrows the same receiver for runtime, restore, metadata and
// publish access. Closing this storage view does not close the receiving owner.
func (s *ProcessStorage) WithLiveOwner(owner *LiveOwner) *ProcessStorage {
	view := s.Borrow()
	if prior := view.liveOwner; prior != nil && prior != owner {
		view.liveBorrowed = maps.Clone(view.liveBorrowed)
		if view.liveBorrowed == nil {
			view.liveBorrowed = map[string]*LiveOwner{}
		}
		prior.mu.Lock()
		for id := range prior.record.Bindings {
			view.liveBorrowed["b"+id] = prior
		}
		prior.mu.Unlock()
	}
	view.liveOwner = owner
	view.liveScope = ""
	view.liveAliases = nil
	return view
}

func (s *ProcessStorage) liveSourceName(ref manifest.Ref) string {
	name := ref.Source
	if name == "" {
		name = s.liveScope
	}
	if alias, ok := s.liveAliases[name]; ok {
		name = alias
	}
	return name
}

// WithLiveBindings maps operation-local names to previously authenticated
// private identities. It never interprets a new address as evidence of identity
// and never creates a second receiving task for a known binding.
func (s *ProcessStorage) WithLiveBindings(bindings map[string]string) (*ProcessStorage, error) {
	view := s.Borrow()
	view.liveAliases = make(map[string]string, len(bindings))
	for name, id := range bindings {
		if (name != "" && !manifest.ValidLiveSourceName(name)) || id == "" {
			return nil, errors.New("invalid Live binding alias")
		}
		private := "b" + id
		known := false
		for _, owner := range []*LiveOwner{s.liveOwner, s.liveBorrowed[private]} {
			if owner != nil {
				if actual, ok := owner.BindingID(private); ok && actual == id {
					known = true
				}
			}
		}
		if !known && s.liveImports != nil {
			s.liveImports.mu.Lock()
			item, ok := s.liveImports.index[private]
			s.liveImports.mu.Unlock()
			known = ok && item.Binding == id
		}
		if !known {
			return nil, fmt.Errorf("Live binding %q is not in this runtime's trusted scope", id)
		}
		view.liveAliases[name] = private
	}
	return view, nil
}

func (s *ProcessStorage) LiveOwner() *LiveOwner {
	if s == nil {
		return nil
	}
	return s.liveOwner
}

// OpenLive returns the exact reader plus its child resolution context. Explicit
// names replace the inherited context; unqualified children keep that context.
func (s *ProcessStorage) OpenLive(ctx context.Context, ref manifest.Ref) (fetch.Stream, *ProcessStorage, error) {
	if s == nil {
		return nil, nil, errors.New("Live source requires a matching local binding, holder or enabled checkpoint receiver")
	}
	name := s.liveSourceName(ref)
	ref.Source = name
	owner, err := s.liveOwnerFor(ctx, name)
	if err != nil {
		return nil, nil, err
	}
	if owner == nil {
		return nil, nil, fmt.Errorf("Live source %q: no exact local, holder or external binding", name)
	}
	stream, name, err := owner.Open(ctx, ref, s.liveScope)
	if err != nil {
		return nil, nil, err
	}
	view := s.WithLiveOwner(owner)
	view.liveAliases = s.liveAliases
	view.liveScope = name
	return stream, view, nil
}

func (s *ProcessStorage) liveOwnerFor(ctx context.Context, name string) (*LiveOwner, error) {
	owner := s.liveOwner
	known := false
	if owner != nil {
		owner.mu.Lock()
		known = owner.record.Aliases[name] != ""
		owner.mu.Unlock()
	}
	if !known {
		if borrowed := s.liveBorrowed[name]; borrowed != nil {
			owner, known = borrowed, true
		}
	}
	if !known {
		imported, found, err := s.liveImports.open(ctx, name)
		if err != nil {
			return nil, err
		}
		if found {
			owner, known = imported, true
		}
	}
	if !known {
		return nil, nil
	}
	return owner, nil
}

// RequiredLiveSources is the read-only prepare query for refs already known to
// the caller. Empty string names the default route. It shares OpenLive's exact
// resolver, never dials an external endpoint and starts no receiving task.
// A root available only online can reveal further names after its actual open.

func (s *ProcessStorage) RequiredLiveSources(ctx context.Context, refs []string) ([]string, error) {
	needed := map[string]bool{}
	for _, raw := range refs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ref, err := manifest.ParseRef(raw)
		if err != nil {
			return nil, err
		}
		if ref.Scheme != manifest.RefSchemeLive {
			continue
		}
		name := s.liveSourceName(ref)
		owner, err := s.liveOwnerFor(ctx, name)
		if err != nil {
			return nil, err
		}
		if owner == nil {
			needed[name] = true
			continue
		}
		if err = owner.refresh(); err != nil {
			return nil, err
		}
		owner.mu.Lock()
		id := owner.record.Aliases[name]
		version := owner.record.Version
		entry := owner.record.Entries[liveObjectKey(id, ref)]
		legacy := version == 1 || entry != nil && entry.Legacy
		owner.mu.Unlock()
		if legacy {
			stream, _, err := owner.openLegacy(ctx, ref, name)
			if err != nil {
				return nil, err
			}
			stream.Close()
			continue
		}
		store, err := holder.NewStore(filepath.Dir(owner.directory))
		if err != nil {
			return nil, err
		}
		record, err := store.Read(liveObjectKey(id, ref))
		if os.IsNotExist(err) {
			needed[name] = true
			continue
		}
		if err != nil {
			return nil, err
		}
		if record.Deleted || record.Deleting {
			return nil, holder.ErrDeleted
		}
		if record.Origin.Ref != ref.Service().String() {
			return nil, holder.ErrConflict
		}
		if record.Complete {
			stream, err := owner.storage.HolderLocal(filepath.Dir(owner.directory))(ctx, record)
			if err != nil {
				return nil, err
			}
			stream.Close()
			continue
		}
		if record.Provider != nil && record.Provider.Peer != nil {
			alive, err := record.Provider.Peer.Alive()
			if err != nil {
				return nil, err
			}
			if alive {
				continue
			}
		}
		needed[name] = true
	}
	var names []string
	for name := range needed {
		names = append(names, name)
	}
	slices.Sort(names)
	return names, nil
}

// OpenStreamWithLocations adds Live routing to the existing unified file
// opener. Paths remain relevant only for file:// and use the same policies.
func (s *ProcessStorage) OpenStreamWithLocations(ctx context.Context, path string, ref manifest.Ref, locations config.RefLocations) (fetch.Stream, error) {
	if ref.Scheme == manifest.RefSchemeLive {
		if size, ok := ctx.Value(deferredLiveDiskKey{}).(int64); ok {
			return s.deferredLiveDisk(ctx, ref, size)
		}
		stream, _, err := s.OpenLive(ctx, ref)
		return stream, err
	}
	return s.OpenFileWithLocations(ctx, path, ref, locations)
}

func (s *ProcessStorage) ScopeLiveRef(raw string) (string, error) {
	ref, err := manifest.ParseRef(raw)
	if err != nil {
		return "", err
	}
	if ref.Scheme == manifest.RefSchemeLive {
		if s == nil {
			return "", errors.New("Live reference has no source resolver")
		}
		name := s.liveSourceName(ref)
		id := ""
		if s.liveOwner != nil {
			s.liveOwner.mu.Lock()
			id = s.liveOwner.record.Aliases[name]
			s.liveOwner.mu.Unlock()
		}
		if id == "" && s.liveBorrowed[name] != nil {
			id, _ = s.liveBorrowed[name].BindingID(name)
		}
		if id == "" {
			if s.liveImports != nil {
				s.liveImports.mu.Lock()
				_, known := s.liveImports.index[name]
				s.liveImports.mu.Unlock()
				if known {
					ref.Source = name
					return ref.String(), nil
				}
			}
			return "", errors.New("Live reference has no exact source binding: " + name)
		}
		ref.Source = "b" + id
	}
	return ref.String(), nil
}

func HasLiveGraph(p *config.PortableSandboxConfig) bool {
	if p == nil {
		return false
	}
	for _, ref := range portableDiskRefs(p) {
		if strings.HasPrefix(ref.raw, "live://") {
			return true
		}
	}
	return false
}

// ScopeLiveGraph preserves routing when a descriptor's child refs are later
// consumed outside that descriptor's immediate metadata-reader context.
func (s *ProcessStorage) ScopeLiveGraph(p *config.PortableSandboxConfig) (*config.PortableSandboxConfig, error) {
	if p == nil || s == nil {
		return p, nil
	}
	replacements := map[string]string{}
	var failure error
	add := func(raw string) {
		if raw == "" || raw == "self" || failure != nil {
			return
		}
		next, err := s.ScopeLiveRef(raw)
		if err != nil {
			failure = err
			return
		}
		if next != raw {
			replacements[raw] = next
		}
	}
	root := func(r config.PortableRootConfig) {
		add(r.Base)
		for _, raw := range r.BaseFromRefs {
			add(raw)
		}
		if r.Overlay != nil {
			add(r.Overlay.Base)
			for _, raw := range r.Overlay.BaseFromRefs {
				add(raw)
			}
		}
	}
	root(p.Boot.Root)
	for _, disk := range p.Boot.Disks {
		root(disk.PortableRootConfig)
	}
	if failure != nil {
		return nil, failure
	}
	if len(replacements) == 0 {
		return p, nil
	}
	return p.RewriteDiskArtifactRefs(replacements)
}

func (s *ProcessStorage) liveIdentityFor(ref manifest.Ref) (liveIdentity, error) {
	if s == nil || s.liveOwner == nil {
		return liveIdentity{}, errors.New("Live inherited source has no binding")
	}
	o := s.liveOwner
	name := s.liveSourceName(ref)
	o.mu.Lock()
	defer o.mu.Unlock()
	id := o.record.Aliases[name]
	binding := o.record.Bindings[id]
	if binding == nil || binding.Scope == "" {
		return liveIdentity{}, errors.New("Live inherited source has no authenticated frozen identity")
	}
	return liveIdentity{SandboxID: o.record.Owner, Anchor: "inherited/" + o.record.Generation + "/" + binding.ID + "/" + binding.Scope + "/" + ref.Service().String()}, nil
}
