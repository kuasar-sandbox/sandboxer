package artifact

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
)

type liveHolderSource struct {
	fetch.Stream
	metadata live.Metadata
}

func (s *liveHolderSource) Metadata() live.Metadata { return s.metadata }
func (s *liveHolderSource) PayloadCommitment() (uint64, [32]byte, bool) {
	return s.metadata.PayloadSize, [32]byte{}, false
}
func (*liveHolderSource) TarStreamDigest(string) ([32]byte, bool) { return [32]byte{}, false }

// Seal fixes the enumerated graph before a checkpoint can retain it. Declared
// cold layers need not have registered yet; their holder opens the same entry.
// New registration requests after sealing must belong to this exact closure.
func (o *LiveOwner) Seal(ctx context.Context, runRoot string) (retErr error) {
	o.mu.Lock()
	if done := o.sealDone; done != nil {
		o.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
		}
		o.mu.Lock()
		err := o.sealErr
		o.mu.Unlock()
		return err
	}
	if o.sealed {
		o.mu.Unlock()
		return nil
	}
	if o.closed || o.closing {
		o.mu.Unlock()
		return os.ErrClosed
	}
	o.sealDone = make(chan struct{})
	defer func() {
		o.sealErr = retErr
		close(o.sealDone)
		o.mu.Unlock()
		go o.maybeCloseUpstream()
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	objects := map[string]live.OpenArtifact{}
	pending := false
	for key := range o.entries {
		record := o.record.Entries[key]
		if record == nil {
			return errors.New("Live receiving object has no binding")
		}
		pending = pending || record.Received == nil
		original, err := manifest.ParseRef(record.Input)
		if err != nil {
			return err
		}
		hash := sha256.Sum256([]byte(original.Path))
		ref, err := manifest.NewLiveRef(manifest.LiveLocator{SandboxID: o.record.Owner, ArtifactID: "holder/" + o.record.Generation + "/" + record.Binding + "/" + hex.EncodeToString(hash[:])})
		if err != nil {
			return err
		}
		ref.DigestScheme, ref.Digest = original.DigestScheme, original.Digest
		record.HolderRef = ref.String()
		original.Source = "b" + record.Binding
		objects[ref.String()] = func(ctx context.Context) (*live.Artifact, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			stream, _, err := o.Open(ctx, original, "")
			if err != nil {
				return nil, err
			}
			metadata := stream.(interface{ Metadata() live.Metadata }).Metadata()
			metadata.Ref = ref.String()
			return &live.Artifact{Metadata: metadata, Source: stream, Close: stream.Close}, nil
		}
	}
	if !pending {
		o.sealed = true
		return nil
	}
	server, err := live.NewServer(o.key, objects, 32)
	if err != nil {
		return err
	}
	scope := server.Scope()
	o.server = server
	generation := o.record.Generation
	o.mu.Unlock()
	holder, err := memorycheckpoint.PrepareLiveHolder(runRoot, generation, hex.EncodeToString(scope[:]), o.ServeHolder)
	o.mu.Lock()
	if err != nil {
		o.server = nil
		return err
	}
	if o.closed || o.closing {
		o.mu.Unlock()
		err := holder.Close()
		o.mu.Lock()
		return errors.Join(os.ErrClosed, err)
	}
	id := holder.Identity()
	o.record.Holder = &id
	if err := o.saveLocked(); err != nil {
		o.record.Holder = nil
		o.mu.Unlock()
		holder.Close()
		o.mu.Lock()
		return err
	}
	o.holder, o.server, o.sealed = holder, server, true
	return nil
}

func (o *LiveOwner) ServeHolder(ctx context.Context, conn net.Conn) error {
	o.mu.Lock()
	server := o.server
	if server == nil || o.closed || o.closing {
		o.mu.Unlock()
		return errors.New("Live holder has no sealed pending graph")
	}
	// A connection owns the fixed closure even during a zero-stream metadata
	// discovery interval. This also allows REGISTER to yield/reopen at limit one.
	if o.holderUsers == 0 {
		o.holderIdle = make(chan struct{})
	}
	o.holderUsers++
	o.mu.Unlock()
	defer func() {
		o.mu.Lock()
		o.holderUsers--
		if o.holderUsers == 0 {
			close(o.holderIdle)
		}
		o.mu.Unlock()
	}()
	return server.ServeConn(ctx, conn)
}

func readLiveOwnerRecord(directory string) (liveOwnerRecord, error) {
	var record liveOwnerRecord
	file, err := os.Open(filepath.Join(directory, ".live", "bindings.json"))
	if err != nil {
		return record, err
	}
	data, err := io.ReadAll(io.LimitReader(file, config.MaxPortableConfigBytes+1))
	err = errors.Join(err, file.Close())
	if err != nil {
		return record, err
	}
	if len(data) > config.MaxPortableConfigBytes {
		return record, errors.New("Live binding record exceeds size limit")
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

// OpenLiveCheckpoint borrows exact completion records or the verified local
// holder. It never creates another receiving owner and never probes externals.
// The checkpoint directory itself is supplied by trusted source provenance.
func (s *ProcessStorage) OpenLiveCheckpoint(ctx context.Context, directory string) (*LiveOwner, error) {
	if s == nil || s.CustomerKeyFunc() == nil {
		return nil, errors.New("Live checkpoint requires customer key")
	}
	directory, err := filepath.Abs(directory)
	if err != nil {
		return nil, err
	}
	pin, err := memorycheckpoint.PinExistingDirectory(directory)
	if err != nil {
		return nil, err
	}
	record, err := readLiveOwnerRecord(directory)
	if err != nil {
		pin.Close()
		return nil, err
	}
	key, err := s.CustomerKeyFunc()()
	if err != nil {
		pin.Close()
		return nil, err
	}
	defer clear(key[:])
	if record.KeyID != liveKeyID(key) {
		pin.Close()
		return nil, errors.New("Live checkpoint key identity mismatch")
	}
	life, cancel := context.WithCancel(ctx)
	o := &LiveOwner{ctx: life, cancel: cancel, directory: filepath.Join(directory, ".live"), key: key, record: record, readOnly: true, sealed: true, entries: map[string]*liveEntry{}, groups: map[string]*live.Group{}, gcPin: pin}
	o.jobCtx, o.jobCancel = context.WithCancel(life)
	o.storage, err = NewProcessStorageWithLocalAccess(s.ManifestConfig(), func() ([32]byte, error) { return o.key, nil }, s.LocalCodec(), s.LocalRequired())
	if err != nil {
		o.Close()
		return nil, err
	}
	if record.Holder != nil {
		id := *record.Holder
		decoded, err := hex.DecodeString(id.Scope)
		if err != nil || len(decoded) != 32 {
			o.Close()
			return nil, errors.New("Live holder has invalid scope")
		}
		var scope [32]byte
		copy(scope[:], decoded)
		group := live.NewVerifiedDialGroup(life, key, scope, func(ctx context.Context) (net.Conn, error) { return memorycheckpoint.DialLiveHolder(ctx, id) })
		for binding := range record.Bindings {
			o.groups[binding] = group
		}
	}
	return o, nil
}

// OpenCheckpointLiveAccess attaches only the record at this exact source
// directory. Absence means ordinary storage. The returned closer belongs to the
// source root, so dependencies can borrow it for that root's complete lifetime.
func (s *ProcessStorage) OpenCheckpointLiveAccess(ctx context.Context, directory string) (*ProcessStorage, io.Closer, error) {
	if directory == "" {
		return s, nil, nil
	}
	view := s
	var closers liveAccessClosers
	_, err := os.Stat(filepath.Join(directory, ".live", "bindings.json"))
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
	index, err := readLiveImports(directory)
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
