package artifact

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/internal/executor"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/internal/gvisorstate"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

// memoryGraphOwner owns every opened backing exactly once, in a flat list.
// Closing a long history cannot recurse through a chain of child Root owners.
type memoryGraphOwner struct {
	mu          sync.Mutex // file-switch callbacks can register directories during traversal
	closers     []io.Closer
	opening     map[string]io.Closer
	pins        []io.Closer
	pool        *checkpointFilePool
	directories map[string]bool
	once        sync.Once
	err         error
}

func (g *memoryGraphOwner) closeOpening() error {
	var err error
	for _, pin := range g.opening {
		err = errors.Join(err, pin.Close())
	}
	g.opening = nil
	return err
}

func (g *memoryGraphOwner) Close() error {
	g.once.Do(func() {
		g.err = errors.Join(g.err, g.closeOpening())
		for i := len(g.closers) - 1; i >= 0; i-- {
			if g.closers[i] != nil {
				g.err = errors.Join(g.err, g.closers[i].Close())
			}
		}
		g.closers = nil
		if g.pool != nil {
			g.err = errors.Join(g.err, g.pool.Close())
		}
		for i := len(g.pins) - 1; i >= 0; i-- {
			g.err = errors.Join(g.err, g.pins[i].Close())
		}
		g.pins = nil
	})
	return g.err
}

// pin serializes registration with asynchronous RAM-to-file switch callbacks.
// An external source without a pre-existing GC lock retains its original open
// FD. Remember that decision even if another opener later creates a GC lock.
func (g *memoryGraphOwner) pin(directory string) (bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if pinned, seen := g.directories[directory]; seen {
		return pinned, nil
	}
	pin, err := memorycheckpoint.PinExistingDirectory(directory)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if g.directories == nil {
		g.directories = make(map[string]bool)
	}
	pinned := err == nil
	g.directories[directory] = pinned
	if pinned {
		g.pins = append(g.pins, pin)
	}
	return pinned, nil
}

// memoryBinding validates the executor's logical domain independently of
// application capacity. The ordered memory graph never loads an ancestor's
// task state to reconstruct the current generation.
func memoryBinding(configJSON []byte, size uint64) (gvisorstate.Identity, error) {
	return gvisorstate.MemoryIdentity(configJSON, size)
}

type memoryOpenNode struct {
	sentry                    gvisorstate.Identity
	config                    *snapshot.Config
	values, candidates, dirty sparse.Source
	local                     bool
}

type memoryOpenFrame struct {
	sentry          gvisorstate.Identity
	descriptor      *memorycheckpoint.Descriptor
	metadata        *snapshotfile.Metadata
	config          *snapshot.Config
	identity        string
	options         SnapshotOpenOptions
	openFile        func(context.Context, string) (fetch.Stream, error)
	top, candidates sparse.Source
	topDirty        []byte
	topEmpty        bool
	parents         []*memoryOpenNode
}

// OpenSnapshot is the common execution/artifact reader. It takes ownership of
// stream on every path. Ordinary Snapshot parsing and memory semantics remain
// those of snapshotfile.Open. Local history is resolved in postorder without a
// checkpoint-count limit or payload copies. Data selection uses the existing
// fetch/snapshot operators; ownership closes iteratively.
func (s *ProcessStorage) OpenSnapshot(ctx context.Context, stream fetch.Stream, opts SnapshotOpenOptions) (_ *snapshotfile.Root, retErr error) {
	if stream == nil {
		return nil, errors.New("snapshot: nil stream")
	}
	descriptor, err := snapshotfile.ReadLocalDescriptor(ctx, stream)
	if err != nil {
		return nil, errors.Join(err, stream.Close())
	}
	if descriptor == nil {
		return snapshotfile.Open(ctx, stream)
	}
	pool := newCheckpointFilePool()
	owners := &memoryGraphOwner{pool: pool}
	transferred := false
	defer func() {
		if !transferred {
			retErr = errors.Join(retErr, owners.Close(), stream.Close())
		}
	}()
	if s == nil {
		return nil, errors.New("memory checkpoint requires process storage")
	}
	root, err := s.newMemoryOpenFrame(ctx, stream, descriptor, opts, owners, true)
	if err != nil {
		return nil, err
	}
	stack := []*memoryOpenFrame{root}
	active := map[string]bool{root.identity: true}
	for len(stack) != 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		frame := stack[len(stack)-1]
		if len(frame.parents) < len(frame.descriptor.Parents) {
			i := len(frame.parents)
			parentStream, err := frame.openFile(ctx, frame.descriptor.Parents[i])
			if err != nil {
				return nil, fmt.Errorf("memory checkpoint parent %d: %w", i, err)
			}
			parentDescriptor, err := snapshotfile.ReadLocalDescriptor(ctx, parentStream)
			if err != nil {
				return nil, errors.Join(err, parentStream.Close())
			}
			if parentDescriptor == nil {
				parent, err := openOrdinaryMemoryNode(ctx, parentStream, owners)
				if err != nil {
					return nil, err
				}
				frame.parents = append(frame.parents, parent)
				continue
			}
			parent, err := s.newMemoryOpenFrame(ctx, parentStream, parentDescriptor, frame.options, owners, false)
			// Only the selected root exposes its descriptor carrier. Historical
			// carriers are metadata-only and need no open fd after this read.
			if err = errors.Join(err, parentStream.Close()); err != nil {
				return nil, err
			}
			if active[parent.identity] {
				return nil, errors.New("memory checkpoint history cycle")
			}
			active[parent.identity] = true
			stack = append(stack, parent)
			continue
		}
		node, view, err := frame.compose(ctx)
		if err != nil {
			return nil, err
		}
		delete(active, frame.identity)
		stack = stack[:len(stack)-1]
		if len(stack) != 0 {
			parent := stack[len(stack)-1]
			parent.parents = append(parent.parents, node)
			continue
		}
		if err := owners.closeOpening(); err != nil {
			return nil, err
		}
		transferred = true
		return snapshotfile.ResolveLocal(stream, root.metadata, node.values, view, owners)
	}
	return nil, errors.New("memory checkpoint: empty resolution stack")
}

func (s *ProcessStorage) newMemoryOpenFrame(ctx context.Context, stream fetch.Stream, descriptor *memorycheckpoint.Descriptor, opts SnapshotOpenOptions, owners *memoryGraphOwner, execution bool) (*memoryOpenFrame, error) {
	if opened, ok := stream.(interface{ ResolvedPath() string }); ok && opened.ResolvedPath() != "" {
		opts.LocalDirectory = filepath.Dir(opened.ResolvedPath())
	}
	if opts.LocalDirectory == "" {
		return nil, errors.New("memory checkpoint has no local carrier directory")
	}
	directory, err := filepath.Abs(opts.LocalDirectory)
	if err == nil {
		directory, err = filepath.EvalSymlinks(directory)
	}
	if err != nil {
		return nil, err
	}
	opts.LocalDirectory = directory
	var objectRecord *holder.Record
	unified := descriptor.Version == memorycheckpoint.ObjectVersion
	if unified {
		store, err := holder.NewStore(directory)
		if err != nil {
			return nil, err
		}
		if owners.opening == nil {
			owners.opening = make(map[string]io.Closer)
		}
		if owners.opening[directory] == nil {
			pin, err := store.PinOpening()
			if err != nil {
				return nil, err
			}
			owners.opening[directory] = pin
		}
		guard, captured, err := store.Protect(descriptor.MemoryID)
		if err != nil {
			return nil, err
		}
		owners.closers = append(owners.closers, guard)
		if !captured.Complete {
			recovered, err := s.recoverMemoryCompletion(ctx, directory, captured)
			if err != nil && !errors.Is(err, holder.ErrInUse) {
				return nil, err
			}
			if err == nil {
				captured = recovered
			}
		}
		objectRecord = &captured
		resolved, err := memorycheckpoint.ResolveDescriptor(directory, *descriptor)
		if err != nil {
			return nil, err
		}
		descriptor = &resolved
	}
	if !unified {
		if _, err := owners.pin(directory); err != nil {
			return nil, err
		}
	}
	var metadata *snapshotfile.Metadata
	if execution {
		metadata, err = snapshotfile.ReadMetadata(ctx, stream)
	} else {
		// CPU/state bodies belong only to the selected execution root, never
		// to its internal historical memory graph.
		var cfg []byte
		cfg, err = snapshotfile.ReadConfig(ctx, stream)
		metadata = &snapshotfile.Metadata{SnapshotConfig: cfg, LocalCheckpoint: descriptor}
	}
	if err != nil {
		return nil, err
	}
	metadata.LocalCheckpoint = descriptor
	cfg, err := canonicalMemoryConfig(metadata.SnapshotConfig)
	if err != nil {
		return nil, err
	}
	var binding gvisorstate.Identity
	if cfg.EffectiveExecutor() == executor.GVisor {
		data := metadata.ConfigJSON
		if !execution {
			data, err = snapshotfile.ReadExecutorConfig(ctx, stream)
			if err != nil {
				return nil, err
			}
		}
		binding, err = memoryBinding(data, descriptor.Size)
		if err != nil {
			return nil, fmt.Errorf("memory checkpoint gvisor binding: %w", err)
		}
	}
	if objectRecord != nil && objectRecord.Complete {
		version, err := memorycheckpoint.ReadVersion(*objectRecord)
		if err != nil {
			return nil, err
		}
		if version != nil {
			if version.CheckpointID != descriptor.CheckpointID || version.Size != descriptor.Size || version.BaseID != memoryBaseID(cfg.FromRefs) {
				return nil, holder.ErrConflict
			}
			view, err := s.openMemoryVersion(ctx, directory, *objectRecord)
			if err != nil {
				return nil, err
			}
			owners.closers = append(owners.closers, view)
			resolved := *descriptor
			resolved.Parents, resolved.WorkingSet = nil, false
			metadata.LocalCheckpoint = &resolved
			return &memoryOpenFrame{sentry: binding, descriptor: &resolved, metadata: metadata, config: cfg, identity: filepath.Join(directory, descriptor.MemoryID), options: opts, top: view, candidates: view}, nil
		}
	}
	openCarrier := func(ctx context.Context, raw string, objectCarrier bool) (fetch.Stream, error) {
		ref, err := manifest.ParseRef(raw)
		if err != nil || ref.Scheme != manifest.RefSchemeFile || ref.Digest == "" {
			return nil, errors.New("memory checkpoint requires a content-identified local file ref")
		}
		path, err := opts.RefLocations.ResolveFile(ref, directory)
		if err != nil {
			return nil, err
		}
		return s.openFile(ctx, path, ref, opts.RefLocations, false, func(physical string) (*checkpointFilePool, error) {
			// The object reader guard pins this object's local map/payload
			// across reopen and RPC-to-file switching. It does not protect
			// arbitrary external parents, which keep the directory-pin policy.
			if unified && objectCarrier && filepath.Dir(physical) == directory {
				return owners.pool, nil
			}
			pinned, err := owners.pin(filepath.Dir(physical))
			if err != nil || !pinned {
				return nil, err
			}
			return owners.pool, nil
		})
	}
	openFile := func(ctx context.Context, raw string) (fetch.Stream, error) {
		return openCarrier(ctx, raw, false)
	}
	openObjectFile := func(ctx context.Context, raw string) (fetch.Stream, error) {
		return openCarrier(ctx, raw, true)
	}
	var payloadFormat string
	var backing io.Closer
	var backingReader io.ReaderAt
	var backingMap *memory.CaptureView
	options := memorycheckpoint.OpenOptions{Directory: directory, OpenFile: openObjectFile, SkipDirectoryPin: true, Local: s.projectedMemoryLocal(directory, *descriptor, openObjectFile)}
	if unified {
		// Completed DIFFs returned above. Only an already-complete, file-backed
		// Holder can pass on its format. In particular a pending Holder must not
		// change this plan when it switches readers during publication.
		if objectRecord.Complete {
			options.Local = func(ctx context.Context, r holder.Record) (fetch.Stream, error) {
				file, err := openObjectFile(ctx, r.LocalRef)
				if err == nil {
					payloadFormat = carrier.Of(file).Format
				}
				return file, err
			}
		}
		opened, openErr := memorycheckpoint.OpenObject(ctx, *descriptor, options)
		err = openErr
		if err == nil {
			backing, backingReader, backingMap = opened, opened.Reader, opened.Map
		}
	} else {
		opened, openErr := memorycheckpoint.OpenTop(ctx, *descriptor, options)
		err = openErr
		if err == nil {
			backing, backingReader, backingMap = opened, opened.Reader, opened.Map
			if provider, ok := backingReader.(carrier.Provider); ok {
				payloadFormat = provider.ArtifactCarrier().Format
			}
		}
	}
	if err != nil {
		return nil, err
	}
	backingOwner := len(owners.closers)
	owners.closers = append(owners.closers, backing)
	topSource, dirty, err := snapshot.CaptureMemory(backingReader, backingMap, descriptor.WorkingSet)
	if err != nil {
		return nil, err
	}
	if payloadFormat != "" {
		topSource = carrier.WithInfo(topSource, carrier.Info{Format: payloadFormat})
	}
	candidates, err := snapshot.DirtyMemory(topSource, dirty)
	if err != nil {
		return nil, err
	}
	// CaptureMemory owns the fixed maps; only actual data needs the backing.
	hasData, allHole := false, true
	for off := uint64(0); off < topSource.Size(); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		run, err := topSource.RunAt(off, topSource.Size()-off)
		if err != nil {
			return nil, err
		}
		allHole = allHole && run.Kind() == sparse.Hole
		if run.Kind() == sparse.Data {
			hasData = true
			break
		}
		off = run.End()
	}
	if !hasData {
		if err := backing.Close(); err != nil {
			return nil, err
		}
		owners.closers[backingOwner] = nil
	}
	if !execution {
		dirty = nil
	}
	return &memoryOpenFrame{sentry: binding, descriptor: descriptor, metadata: metadata, config: cfg,
		identity: filepath.Join(directory, descriptor.MemoryID), options: opts, openFile: openFile,
		top: topSource, candidates: candidates, topDirty: dirty, topEmpty: allHole}, nil
}

func canonicalMemoryConfig(raw []byte) (*snapshot.Config, error) {
	cfg, err := snapshot.ParseConfig(raw)
	if err != nil {
		return nil, err
	}
	canonical, err := snapshot.MarshalConfig(cfg)
	if err != nil || string(canonical) != string(raw) {
		return nil, errors.New("memory checkpoint snapshot.cfg is not canonical")
	}
	return cfg, nil
}

func openOrdinaryMemoryNode(ctx context.Context, stream fetch.Stream, owners *memoryGraphOwner) (*memoryOpenNode, error) {
	root, err := snapshotfile.Open(ctx, stream)
	if err != nil {
		return nil, err
	}
	// FullStream owns the carrier without retaining the historical CPU/state
	// or dirty metadata slices stored in Root.
	owners.closers = append(owners.closers, root.FullStream)
	cfg, err := canonicalMemoryConfig(root.SnapshotConfig)
	if err != nil {
		return nil, err
	}
	var binding gvisorstate.Identity
	if cfg.EffectiveExecutor() == executor.GVisor {
		binding, err = memoryBinding(root.ConfigJSON, root.Memory.Size())
		if err != nil {
			return nil, err
		}
	}
	candidates, err := snapshot.DirtyMemory(root.Memory, root.MemoryDirty)
	if err != nil {
		return nil, err
	}
	return &memoryOpenNode{sentry: binding, config: cfg, values: root.Memory, candidates: candidates, dirty: candidates}, nil
}

func (f *memoryOpenFrame) compose(ctx context.Context) (*memoryOpenNode, *snapshotfile.LocalCheckpointView, error) {
	var parentValues, parentCandidates []sparse.Source
	var singleHistory sparse.Source
	for i, parent := range f.parents {
		if f.config.EffectiveExecutor() != parent.config.EffectiveExecutor() {
			return nil, nil, fmt.Errorf("memory checkpoint parent[%d] executor mismatch: child=%s parent=%s", i, f.config.EffectiveExecutor(), parent.config.EffectiveExecutor())
		}
		if f.config.EffectiveExecutor() == executor.GVisor && (f.sentry.Build == "" || parent.sentry != f.sentry) {
			return nil, nil, fmt.Errorf("memory checkpoint parent[%d] gvisor identity mismatch", i)
		}
		if parent.values.Size() != f.descriptor.Size {
			return nil, nil, errors.New("memory checkpoint parent size mismatch")
		}
		expected := f.config.FromRefs
		if !parent.local {
			expected = append(append([]string(nil), f.descriptor.Parents[i+1:]...), expected...)
		}
		candidate := parent.candidates
		singleHistory = parent.dirty
		if !SnapshotParentViewEqual(parent.config.FromRefs, expected) {
			// Dirty is a hint relative to the complete ordered suffix. Preserve
			// every explicit value if that suffix cannot be proved.
			candidate = parent.values
			singleHistory = parent.values
		}
		parentValues = append(parentValues, parent.values)
		parentCandidates = append(parentCandidates, candidate)
	}
	var history, historyFull, historyCandidates sparse.Source
	var err error
	if len(parentValues) != 0 {
		historyFull = layerMemorySources(parentValues...)
		historyCandidates = layerMemorySources(parentCandidates...)
		if len(parentValues) == 1 && singleHistory != nil {
			history = singleHistory
		} else {
			history, err = snapshot.SelectMemory(historyFull, historyCandidates)
		}
		if err != nil {
			return nil, nil, err
		}
	}
	values, candidates := f.top, f.candidates
	if history != nil {
		values = layerMemorySources(f.top, history)
		// Candidates carry addresses only. Reusing the selected value expression
		// here doubles traversal at each generation. Every candidate already
		// has a value in its parent's view, so this preserves exact coverage.
		candidates = layerMemorySources(f.candidates, historyCandidates)
	}
	var dirty sparse.Source
	if history == nil {
		// DirtyMemory already selected these values from the only input.
		// With no filtering it is the original payload, including its format.
		dirty = candidates
	} else if f.topEmpty {
		// An all-Hole capture leaves the already-selected history unchanged.
		// Reuse that expression instead of wrapping it in another identity selection.
		values, dirty, candidates = history, history, historyCandidates
	} else {
		dirty, err = snapshot.SelectMemory(values, candidates)
	}
	if err != nil {
		return nil, nil, err
	}
	view := &snapshotfile.LocalCheckpointView{Descriptor: *f.descriptor,
		Top: f.top, TopDirty: f.topDirty, Dirty: dirty,
		History: history, HistoryFull: historyFull}
	return &memoryOpenNode{sentry: f.sentry, config: f.config, values: values, candidates: candidates, dirty: dirty, local: true}, view, nil
}
