package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"io"
	"os"
	"path/filepath"
)

type liveHolderSource struct {
	fetch.Stream
	metadata live.Metadata
}

func (s *liveHolderSource) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	return carrier.RunAtContext(ctx, s.Stream, off, limit)
}

func (s *liveHolderSource) Metadata() live.Metadata { return s.metadata }
func (s *liveHolderSource) PayloadCommitment() (uint64, [32]byte, bool) {
	return s.metadata.PayloadSize, [32]byte{}, false
}
func (*liveHolderSource) TarStreamDigest(string) ([32]byte, bool) { return [32]byte{}, false }

// This is a read projection, never a second writable content record. The
// legacy structure stays only at the completed-artifact normalization boundary.
func readLiveOwnerRecord(directory string) (liveOwnerRecord, error) {
	store, err := holder.NewStore(directory)
	if err != nil {
		return liveOwnerRecord{}, err
	}
	generation, bindings, err := store.Bindings()
	if err != nil {
		return liveOwnerRecord{}, err
	}
	if generation == "" {
		return readLegacyLiveOwnerRecord(directory)
	}
	sid, err := store.Sandbox("")
	if err != nil {
		return liveOwnerRecord{}, err
	}
	result := liveOwnerRecord{Owner: sid, Version: 2, Generation: generation, Aliases: map[string]string{}, Bindings: map[string]*liveBinding{}, Entries: map[string]*liveEntryRecord{}}
	// Completed legacy objects remain individually addressable when this
	// directory also contains new Holder records. New aliases cannot overwrite
	// the canonical b<ID> identity of a retained legacy layer.
	legacy, legacyErr := readLegacyLiveOwnerRecord(directory)
	if legacyErr == nil {
		if sid != "" && sid != legacy.Owner {
			return result, holder.ErrConflict
		}
		result.Owner, result.Generation = legacy.Owner, legacy.Generation
		result.KeyID = legacy.KeyID
		for name, id := range legacy.Aliases {
			result.Aliases[name] = id
		}
		for id, binding := range legacy.Bindings {
			result.Bindings[id] = binding
			result.Aliases["b"+id] = id
		}
		for id, entry := range legacy.Entries {
			entry.Legacy = true
			result.Entries[id] = entry
		}
	} else if !os.IsNotExist(legacyErr) {
		return result, legacyErr
	}
	for name, b := range bindings {
		if result.KeyID != "" && result.KeyID != b.KeyID {
			return result, holder.ErrConflict
		}
		result.KeyID = b.KeyID
		if old := result.Aliases[name]; old != "" && old != b.ID && name == "b"+old {
			return result, holder.ErrConflict
		}
		result.Aliases[name] = b.ID
		result.Aliases["b"+b.ID] = b.ID
		result.Bindings[b.ID] = &liveBinding{ID: b.ID, Scope: b.Scope}
	}
	records, err := store.Records()
	if err != nil {
		return result, err
	}
	for _, r := range records {
		if r.Origin.Kind != "live" {
			continue
		}
		if result.Bindings[r.Origin.Binding] == nil {
			return result, holder.ErrConflict
		}
		e := &liveEntryRecord{Binding: r.Origin.Binding, Input: r.Origin.Ref, Source: "b" + r.Origin.Binding, Error: r.Error, Released: r.Deleting || r.Deleted}
		if r.Metadata != nil {
			m := r.Metadata
			e.Metadata = live.Metadata{Ref: r.Origin.Ref, Role: m.Role, Entry: m.Entry, Size: m.Size, PayloadSize: m.PayloadSize}
		}
		if r.Complete {
			var received LiveReceived
			if err = json.Unmarshal(r.Evidence, &received); err != nil {
				return result, err
			}
			if received.LocalRef != r.LocalRef {
				return result, holder.ErrConflict
			}
			e.Received = &received
		}
		result.Entries[r.ID] = e
	}
	return result, nil
}
func readLegacyLiveOwnerRecord(directory string) (liveOwnerRecord, error) {
	var record liveOwnerRecord
	file, err := os.Open(filepath.Join(directory, ".live", "bindings.json"))
	if err != nil {
		return record, err
	}
	data, err := io.ReadAll(file)
	err = errors.Join(err, file.Close())
	if err != nil {
		return record, err
	}
	if err := strictLiveJSON(data, &record); err != nil {
		return record, err
	}
	if record.Version != 1 || record.Owner == "" || record.Generation == "" || record.KeyID == "" || record.Bindings == nil || record.Aliases == nil || record.Entries == nil {
		return record, errors.New("invalid Live checkpoint binding record")
	}
	for name, id := range record.Aliases {
		if name != "" && !manifest.ValidLiveSourceName(name) {
			return record, errors.New("invalid saved Live source name")
		}
		if record.Bindings[id] == nil || record.Bindings[id].ID != id {
			return record, errors.New("invalid saved Live binding")
		}
	}
	for key, e := range record.Entries {
		if e == nil {
			return record, errors.New("null Live entry")
		}
		ref, err := manifest.ParseRef(e.Input)
		pendingMetadata := e.Received == nil && e.Metadata == (live.Metadata{})
		if err != nil || ref.Scheme != manifest.RefSchemeLive || ref.String() != ref.Service().String() || liveObjectKey(e.Binding, ref) != key || record.Bindings[e.Binding] == nil || (!pendingMetadata && (e.Metadata.Ref != e.Input || e.Metadata.Validate() != nil)) {
			return record, errors.New("invalid saved Live object identity")
		}
	}
	return record, nil
}

func (s *ProcessStorage) OpenLiveCheckpoint(ctx context.Context, directory string) (*LiveOwner, error) {
	if s == nil || s.CustomerKeyFunc() == nil {
		return nil, errors.New("Live checkpoint requires customer key")
	}
	directory, err := filepath.Abs(directory)
	if err != nil {
		return nil, err
	}
	record, err := readLiveOwnerRecord(directory)
	if err != nil {
		return nil, err
	}
	key, err := s.CustomerKeyFunc()()
	if err != nil {
		return nil, err
	}
	defer clear(key[:])
	if record.KeyID != liveKeyID(key) {
		return nil, holder.ErrConflict
	}
	private := ".holder"
	if record.Version == 1 {
		private = ".live"
	}
	o := &LiveOwner{directory: filepath.Join(directory, private), key: key, record: record, readOnly: true, sealed: true, inputs: map[string]live.Input{}}
	o.storage, err = NewProcessStorageWithLocalAccess(s.ManifestConfig(), func() ([32]byte, error) { return o.key, nil }, s.LocalCodec(), s.LocalRequired())
	if err != nil {
		return nil, err
	}
	return o, nil
}

// Local snapshots and sandbox files may also live in ordinary shared or
// read-only directories. Only open a Holder store when checkpoint state exists.
func hasCheckpointLiveState(directory string) (bool, error) {
	for _, name := range []string{".holder", ".live"} {
		if _, err := os.Lstat(filepath.Join(directory, name)); !os.IsNotExist(err) {
			return err == nil, err
		}
	}
	return false, nil
}

func (s *ProcessStorage) OpenCheckpointLiveAccess(ctx context.Context, directory string) (*ProcessStorage, io.Closer, error) {
	if directory == "" {
		return s, nil, nil
	}
	view := s
	var closers liveAccessClosers
	hasState, err := hasCheckpointLiveState(directory)
	if err != nil {
		return nil, nil, err
	}
	var index map[string]liveImport
	if hasState {
		_, err = readLiveOwnerRecord(directory)
		if err == nil && (s.liveOwner == nil || !sameCheckpointDirectory(filepath.Dir(s.liveOwner.directory), directory)) {
			owner, err := s.OpenLiveCheckpoint(ctx, directory)
			if err != nil {
				return nil, nil, fmt.Errorf("checkpoint Live bindings: %w", err)
			}
			view = s.WithLiveOwner(owner)
			closers = append(closers, owner)
		} else if err != nil && !os.IsNotExist(err) {
			return nil, nil, err
		}
		index, err = readLiveImports(directory)
	}
	if err == nil || os.IsNotExist(err) {
		if index == nil {
			index = map[string]liveImport{}
		}
		if s.liveImports != nil {
			s.liveImports.mu.Lock()
			for name, item := range s.liveImports.index {
				if next, exists := index[name]; exists && next != item {
					s.liveImports.mu.Unlock()
					closers.Close()
					return nil, nil, errors.New("Live import binding identity changed")
				}
				index[name] = item
			}
			s.liveImports.mu.Unlock()
		}
		if prior := s.liveOwner; prior != nil && prior != view.liveOwner {
			prior.mu.Lock()
			for id, binding := range prior.record.Bindings {
				if binding.Scope != "" {
					index["b"+id] = liveImport{Directory: filepath.Dir(prior.directory), Generation: prior.record.Generation, Binding: id}
				}
			}
			prior.mu.Unlock()
		}
		if len(index) == 0 {
			if len(closers) == 0 {
				return view, nil, nil
			}
			return view, closers, nil
		}
		imports := &liveImportResolver{storage: s.Borrow(), index: index, opened: map[string]*liveImportedOwner{}}
		view = view.Borrow()
		view.liveImports = imports
		closers = append(closers, imports)
	} else if !os.IsNotExist(err) {
		closers.Close()
		return nil, nil, err
	}
	if len(closers) == 0 {
		return view, nil, nil
	}
	return view, closers, nil
}
