package artifact

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestbundle "github.com/kuasar-sandbox/accelerator/pkg/manifest/bundle"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/ingest"
	"github.com/kuasar-sandbox/accelerator/pkg/readerr"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	storeclient "github.com/kuasar-sandbox/accelerator/pkg/store/client"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/internal/readretry"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

type LogicalRole string

const (
	RoleImage    LogicalRole = "image"
	RoleOverlay  LogicalRole = "overlay"
	RoleSandbox  LogicalRole = "sandbox"
	RoleSnapshot LogicalRole = "snapshot"
)

type PublishResult struct {
	Role LogicalRole
	Ref  string
	// SandboxRef is the final E, including its selected carrier binding.
	SandboxRef string
	// Refs reports whether both applicable final reference groups are complete.
	// Group entries retain full internal source scope until Report is called.
	Refs         bool
	SnapshotRefs []string
	SandboxRefs  []string
	// RemovedRefs retain full internal source scope. Use Report for public output.
	RemovedRefs []string
}

// Publisher publishes logical image/E/S roots and their selected graphs. Input
// carrier lookup and target writing are separate from logical roles; no
// artifact registry or metadata entry participates in role detection.
type Publisher struct {
	storage   *ProcessStorage
	locations config.RefLocations
	target    publishTarget
	live      *livePublishTarget
	mode      string
	logf      func(string, ...any)

	memoMu             *sync.Mutex
	diskMemo           map[string]string
	memoryMemo         map[string]string
	visiting           map[string]struct{}
	report             *publicationReport
	transientLocations map[string]bool
	checkpointPins     *PinnedDiffCheckpoints
	// frozenSources holds logical views, never payload copies. Their owners
	// remain pinned until the operation's cleanup completes.
	frozenSources   map[string]fetch.Stream
	sourceDirectory string
	sourcePaths     map[string]string
}

type publishTarget interface {
	Put(context.Context, LogicalRole, sparse.Source) (string, error)
	Close() error
}

type bundlePublishPlan struct {
	path              string
	role              LogicalRole
	root              store.ContentKey
	opened            *OpenedFile
	exactRoot         manifestbundle.ExactManifest
	exactDependencies []manifestbundle.ExactManifest
	// selectedSources records the exact Bundle ref chosen for each selected
	// dependency. An empty ref means the current root Bundle.
	selectedSources map[store.ContentKey]string
	// locatedExact are selected Bundle dependencies whose named refs remain
	// unchanged instead of being copied into the destination location.
	locatedExact       map[store.ContentKey]struct{}
	remoteDependencies int
	keyFn              ingest.CustomerKeyFunc
	decryptor          manifestcrypto.Decryptor
}

type bundlePublishTarget interface {
	PutBundle(context.Context, bundlePublishPlan) (string, error)
}

type manifestPublishTarget struct {
	cfg    *config.ManifestConfig
	ing    ingest.Ingester
	client *storeclient.Client
	logf   func(string, ...any)
}

type publishStoreObject struct {
	generation store.Generation
	partition  store.Partition
	key        store.ContentKey
}

type publishPutFlight struct {
	done  chan struct{}
	isNew bool
	err   error
}

// deduplicatingStoreWriter preserves the configured Store pool for distinct
// objects while serializing concurrent writes of one physical object. The
// filesystem Store accepts content-addressed dedup, but two same-key streams
// can both pass Exists before either commit becomes visible. Coalescing at the
// publisher boundary prevents that race without reducing graph upload
// parallelism or changing the accelerator Store contract.
type deduplicatingStoreWriter struct {
	inner ingest.StoreWriter

	mu      sync.Mutex
	flights map[publishStoreObject]*publishPutFlight
	onWait  func() // deterministic test barrier; nil in production
}

func newDeduplicatingStoreWriter(inner ingest.StoreWriter) *deduplicatingStoreWriter {
	return &deduplicatingStoreWriter{
		inner: inner, flights: make(map[publishStoreObject]*publishPutFlight),
	}
}

func (w *deduplicatingStoreWriter) AdmitWrite(ctx context.Context) (store.WriteAdmission, error) {
	return w.inner.AdmitWrite(ctx)
}

func (w *deduplicatingStoreWriter) PoolSize() int {
	if sized, ok := w.inner.(interface{ PoolSize() int }); ok {
		return sized.PoolSize()
	}
	return 1
}

func (w *deduplicatingStoreWriter) Put(ctx context.Context, admission store.WriteAdmission, partition store.Partition, key store.ContentKey, data []byte) (bool, error) {
	object := publishStoreObject{generation: admission.Generation, partition: partition, key: key}
	w.mu.Lock()
	if flight := w.flights[object]; flight != nil {
		onWait := w.onWait
		w.mu.Unlock()
		if onWait != nil {
			onWait()
		}
		select {
		case <-flight.done:
			// Only the leader can have created the physical object. Followers
			// are dedup hits even when the leader reports isNew=true.
			return false, flight.err
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	flight := &publishPutFlight{done: make(chan struct{})}
	w.flights[object] = flight
	w.mu.Unlock()

	flight.isNew, flight.err = w.inner.Put(ctx, admission, partition, key, data)
	w.mu.Lock()
	delete(w.flights, object)
	close(flight.done)
	w.mu.Unlock()
	return flight.isNew, flight.err
}

type manifestPublishStoreWriter struct {
	client     *storeclient.Client
	generation store.Generation
}

func (w *manifestPublishStoreWriter) AdmitWrite(ctx context.Context) (store.WriteAdmission, error) {
	if w.generation == "" {
		return w.client.AdmitWrite(ctx)
	}
	return w.client.AdmitWriteFor(ctx, w.generation)
}

func (w *manifestPublishStoreWriter) Put(ctx context.Context, admission store.WriteAdmission, partition store.Partition, key store.ContentKey, data []byte) (bool, error) {
	return w.client.Put(ctx, admission, partition, key, data)
}

func (w *manifestPublishStoreWriter) PoolSize() int { return w.client.PoolSize() }

func (t *manifestPublishTarget) Put(ctx context.Context, role LogicalRole, source sparse.Source) (string, error) {
	result, err := t.ing.Ingest(ctx, carrier.WithLayoutContext(ctx, source), ingest.IngestOption{})
	if err != nil {
		return "", fmt.Errorf("publish %s to manifest store: %w", role, err)
	}
	ref := "manifest://" + manifest.HexKey(result.ManifestKey)
	if t.logf != nil {
		t.logf("publish: %s -> %s (stored=%d dedup=%d)", role, ref, result.StoredChunks, result.DedupChunks)
	}
	return ref, nil
}

func (t *manifestPublishTarget) Close() error {
	if t == nil || t.client == nil {
		return nil
	}
	return t.client.Close()
}

func (t *manifestPublishTarget) PutBundle(ctx context.Context, plan bundlePublishPlan) (string, error) {
	if plan.keyFn == nil || plan.decryptor == nil || plan.exactRoot.Reader == nil {
		return "", errors.New("publish Bundle to manifest store: exact source verification is unavailable")
	}
	customerKey, err := plan.keyFn()
	if err != nil {
		return "", err
	}
	defer clear(customerKey[:])
	if err := manifestbundle.UploadExactManifests(
		ctx,
		plan.exactRoot,
		plan.exactDependencies,
		customerKey,
		plan.decryptor,
		t.client,
		manifestbundle.VerifyOptions{},
	); err != nil {
		return "", fmt.Errorf("publish Bundle exact upload: %w", err)
	}
	ref := "manifest://" + manifest.HexKey(plan.root)
	if t.logf != nil {
		t.logf("publish: exact Bundle %s -> %s (bundled_dependencies=%d remote_dependencies=%d)",
			plan.role, ref, len(plan.exactDependencies), plan.remoteDependencies)
	}
	return ref, nil
}

// NewManifestPublisher publishes every selected logical object through one
// manifest ingester. Root Manifest objects are written after their Chunks by
// both Publish and PublishSource.
func NewManifestPublisher(storage *ProcessStorage, cfg *config.ManifestConfig, locations config.RefLocations, logf func(string, ...any)) (*Publisher, error) {
	if storage == nil || cfg == nil {
		return nil, errors.New("publish: process storage and manifest config are required")
	}
	if storage.CustomerKeyFunc() == nil {
		return nil, errors.New("publish: customer key resolver is required")
	}
	if cfg.Store.Endpoint == "" {
		return nil, errors.New("manifest: store.endpoint required for ingest")
	}
	timeout, err := optionalDuration(cfg.Store.Timeout, "store.timeout")
	if err != nil {
		return nil, err
	}
	client, err := storeclient.New(cfg.Store.Endpoint, cfg.Store.Pool, timeout)
	if err != nil {
		return nil, fmt.Errorf("manifest: dial store: %w", err)
	}
	generation := store.Generation(cfg.Manifest.WriteGeneration)
	if generation != "" {
		if err := store.ValidateGeneration(generation); err != nil {
			return nil, errors.Join(fmt.Errorf("manifest: write_generation: %w", err), client.Close())
		}
	}
	writer := newDeduplicatingStoreWriter(&manifestPublishStoreWriter{client: client, generation: generation})
	ing, err := cfg.NewIngesterWithWriter(storage.CustomerKeyFunc(), nil, writer)
	if err != nil {
		return nil, errors.Join(err, client.Close())
	}
	return newPublisher(storage, locations, &manifestPublishTarget{
		cfg: cfg, ing: ing, client: client, logf: logf,
	}, logf), nil
}

// NewLocationPublisher writes content-addressed file carriers into one trusted
// named location using the configured ref crypto policy.
func NewLocationPublisher(storage *ProcessStorage, location, directory string, locations config.RefLocations, logf func(string, ...any)) (*Publisher, error) {
	if location == "" {
		return nil, errors.New("publish: named location is required")
	}
	return newDirectoryPublisher(storage, location, directory, locations, logf)
}

// NewDirectoryPublisher publishes anonymous basename references using the
// shared directory commit protocol and the local reference crypto policy.
func NewDirectoryPublisher(storage *ProcessStorage, directory string, locations config.RefLocations, logf func(string, ...any)) (*Publisher, error) {
	return newDirectoryPublisher(storage, "", directory, locations, logf)
}

func newDirectoryPublisher(storage *ProcessStorage, location, directory string, locations config.RefLocations, logf func(string, ...any)) (*Publisher, error) {
	if storage == nil {
		return nil, errors.New("publish: process storage is required")
	}
	probe := manifest.Ref{Scheme: manifest.RefSchemeFile, Path: "probe.sandbox", Location: location}
	if err := probe.Validate(); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(directory) {
		return nil, fmt.Errorf("publish location directory must be absolute: %q", directory)
	}
	// Validate an existing target without creating it before source preflight.
	if info, err := os.Lstat(directory); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return nil, errors.New("publish directory must be a directory, not a symlink")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if location == "" {
		return newPublisher(storage, locations, newLocationPublishTarget("", filepath.Clean(directory), storage.LocalCodec(), storage.LocalRequired(), logf), logf), nil
	}
	ref, err := storage.refAccess()
	if err != nil {
		return nil, err
	}
	codec, err := ref.resolve()
	if err != nil {
		return nil, err
	}
	target := newLocationPublishTarget(
		location,
		filepath.Clean(directory),
		codec,
		codec != nil,
		logf,
	)
	return newPublisher(storage, locations, target, logf), nil
}

func newPublisher(storage *ProcessStorage, locations config.RefLocations, target publishTarget, logf func(string, ...any)) *Publisher {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &Publisher{
		storage: storage, locations: locations, target: target, logf: logf,
		memoMu: &sync.Mutex{}, diskMemo: make(map[string]string), memoryMemo: make(map[string]string), visiting: make(map[string]struct{}),
	}
}

func (p *Publisher) Close() error {
	if p == nil || p.target == nil {
		return nil
	}
	err := p.target.Close()

	return err
}

type publishScope struct {
	liveAccess  *ProcessStorage
	live        liveIdentity
	format      string // actual carrier of the selected object; empty for new payload/Store
	fetcher     fetch.Fetcher
	relativeDir string
	carrier     string
	bindings    map[string]string
	// unbound marks aliases selected from a borrowed carrier without a public identity.
	unbound map[string]bool
	current *manifestbundle.Reader
}

// PublishSource publishes one already-assembled logical image, Sandbox or Snapshot
// source directly to this Publisher's target. The caller retains ownership of
// source and must keep it valid until PublishSource returns. Dependencies named
// by a Sandbox source must already be portable; this method deliberately does
// not infer a graph from filenames or extensions. Snapshot callers must supply
// their already-known portable sandbox_ref as the final argument; no scan is made.
func (p *Publisher) PublishSource(ctx context.Context, role LogicalRole, source sparse.Source, sandboxRef ...string) (PublishResult, error) {
	if p == nil || p.target == nil {
		return PublishResult{}, errors.New("publish source: publisher is not initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return PublishResult{}, err
	}
	if source == nil {
		return PublishResult{}, errors.New("publish source: logical source is required")
	}
	switch role {
	case RoleImage, RoleSandbox, RoleSnapshot:
	default:
		return PublishResult{}, fmt.Errorf("publish source: unsupported root role %q", role)
	}
	var knownE string
	if role == RoleSnapshot {
		if len(sandboxRef) != 1 {
			return PublishResult{}, errors.New("publish Snapshot source: known sandbox ref is required")
		}
		parsed, err := manifest.ParseRef(sandboxRef[0])
		if err != nil || !parsed.Portable() || !parsed.Runtime.IsZero() {
			return PublishResult{}, errors.New("publish Snapshot source: portable sandbox ref is required")
		}
		knownE = parsed.String()
	} else if len(sandboxRef) != 0 {
		return PublishResult{}, errors.New("publish source: sandbox ref metadata is only valid for Snapshot")
	}
	ref, err := p.put(ctx, role, source, "")
	if err != nil {
		return PublishResult{}, err
	}
	if role == RoleSandbox {
		knownE = ref
	}
	return PublishResult{Role: role, Ref: ref, SandboxRef: knownE, RemovedRefs: []string{}}, nil
}

// Publish auto-detects exactly one strict logical root and publishes its graph.
func (p *Publisher) Publish(ctx context.Context, input string) (result PublishResult, retErr error) {
	if p == nil || p.storage == nil || p.target == nil {
		return PublishResult{}, errors.New("publish: publisher is not initialized")
	}
	p = p.operation()
	rootRef, scope, err := p.normalizeRoot(input)
	if err != nil {
		return PublishResult{}, err
	}
	root, err := manifest.ParseRef(rootRef)
	if err != nil {
		return PublishResult{}, err
	}
	// Publication rewrites the content graph using base identities. Only the
	// public reference to this same snapshot keeps its runtime declaration;
	// sibling Sandbox/disk members and physical carriers never inherit it.
	rootRef = root.Base().String()
	defer func() {
		if retErr != nil || result.Role != RoleSnapshot || root.Runtime.IsZero() {
			return
		}
		result, retErr = result.withSnapshotRuntime(root.Runtime, scopedRef(rootRef, scope))
	}()
	p.original(rootRef, scope)
	stream, childScope, err := p.open(ctx, rootRef, scope)
	if err != nil {
		return PublishResult{}, err
	}
	if opened, ok := stream.(*OpenedFile); ok && opened.Format() == FileFormatManifestBundle {
		return p.publishBundle(ctx, rootRef, scope, childScope, opened, !root.Runtime.IsZero())
	}
	sandboxRoot, sandboxErr := sandboxfile.Open(ctx, stream)
	if sandboxErr == nil {
		if !root.Runtime.IsZero() {
			return PublishResult{}, errors.Join(errors.New("runtime declaration requires a Snapshot root"), sandboxRoot.Close())
		}
		ref, err := p.publishSandboxRoot(ctx, rootRef, childScope, sandboxRoot)
		if err != nil {
			return PublishResult{Role: RoleSandbox}, err
		}
		return p.result(RoleSandbox, ref, ref)
	}
	if readretry.IsTerminal(sandboxErr) || readerr.IsPermanent(sandboxErr) {
		return PublishResult{}, sandboxErr
	}
	stream, childScope, err = p.open(ctx, rootRef, scope)
	if err != nil {
		return PublishResult{}, errors.Join(sandboxErr, err)
	}
	snapshotRoot, snapshotErr := p.openSnapshot(ctx, stream, childScope)
	if snapshotErr != nil {
		return PublishResult{}, fmt.Errorf("publish: logical root is neither a strict .sandbox nor .snapshot: %w", errors.Join(sandboxErr, snapshotErr))
	}
	ref, e, err := p.publishSnapshotRoot(ctx, rootRef, childScope, snapshotRoot)
	if err != nil {
		return PublishResult{Role: RoleSnapshot}, err
	}
	return p.result(RoleSnapshot, ref, e)
}

func (p *Publisher) publishSandboxRoot(ctx context.Context, identity string, scope publishScope, root *sandboxfile.Root) (ref string, retErr error) {
	if HasLiveGraph(root.Portable) && scope.liveAccess == nil {
		access, closer, err := p.storage.OpenCheckpointLiveAccess(ctx, scope.relativeDir)
		if err != nil {
			root.Close()
			return "", err
		}
		scope.liveAccess = access
		if closer != nil {
			if p.live != nil {
				// Register the owner before its readers: plan shutdown closes
				// in reverse order and the owner waits for those borrows.
				p.live.retain(closer.Close)
			} else {
				defer func() { retErr = errors.Join(retErr, closer.Close()) }()
			}
		}
	}
	if id := liveSourceIdentity(root.FullStream); id.Anchor != "" {
		scope.live = id
	}
	defer func() {
		retErr = errors.Join(retErr, p.release(root.Close))
		if retErr != nil {
			ref = ""
		}
	}()
	if root.Checkpoint != nil {
		materialized, cleanup, err := p.materializeCheckpointRoot(ctx, scope, root)
		if err != nil {
			return "", err
		}
		defer func() { retErr = errors.Join(retErr, p.release(cleanup)) }()
		scope.format = "" // fixed DIFF versions generate a new payload
		return p.publishSandboxRoot(ctx, identity, scope, materialized)
	}
	refs := portableDiskRefs(root.Portable)
	for _, dependency := range refs {
		p.original(dependency.raw, scope)
	}
	roles := make(map[string]rewriteUse, len(refs))
	for _, dependency := range refs {
		if previous, seen := roles[dependency.raw]; seen && (previous == rewriteImage) != (dependency.use == rewriteImage) {
			return "", fmt.Errorf("publish Sandbox dependency %q is used as both root image and disk layer", dependency.raw)
		}
		// Both legacy and pure readers can consume an intact layer. A legacy
		// reader unwraps an E itself, while the pure reader needs every byte.
		if roles[dependency.raw] != rewritePureDisk {
			roles[dependency.raw] = dependency.use
		}
	}
	if err := p.enter("sandbox:" + identity); err != nil {
		return "", err
	}
	defer p.leave("sandbox:" + identity)
	replacements := make(map[string]string, len(refs))
	for i := len(refs) - 1; i >= 0; i-- {
		raw := refs[i].raw
		if _, done := replacements[raw]; done {
			continue
		}
		published, err := p.publishDisk(ctx, raw, scope, roles[raw])
		if err != nil {
			return "", fmt.Errorf("publish Sandbox dependency %q: %w", raw, err)
		}
		replacements[raw] = published
	}
	rewritten, err := root.Portable.RewriteDiskArtifactRefs(replacements)
	if err != nil {
		return "", err
	}
	runtimeConfig, err := config.MarshalPortableSandboxConfig(rewritten)
	if err != nil {
		return "", err
	}
	source, err := sandboxfile.BuildSourceContext(ctx, root.Payload, root.ImageConfig, runtimeConfig)
	if err != nil {
		return "", err
	}
	p.sandboxGroup(rewritten)
	if p.live != nil {
		unchanged := true
		for raw, published := range replacements {
			unchanged = unchanged && published == raw
		}
		if unchanged {
			if portable, keep, err := p.keepPortable(ctx, identity, scope); err != nil {
				return "", err
			} else if keep {
				return portable, nil
			}
		}
	}
	return p.put(ctx, RoleSandbox, source, scope.format, scope.live)
}

func (p *Publisher) publishSnapshotRoot(ctx context.Context, identity string, scope publishScope, root *snapshotfile.Root) (ref string, e string, retErr error) {
	if id := liveSourceIdentity(root.FullStream); id.Anchor != "" {
		scope.live = id
	}
	defer func() {
		retErr = errors.Join(retErr, p.release(root.Close))
		if retErr != nil {
			ref, e = "", ""
		}
	}()
	if root.LocalCheckpoint != nil {
		materialized, cleanup, err := p.materializeMemoryCheckpointRoot(ctx, root)
		if err != nil {
			return "", "", err
		}
		defer func() { retErr = errors.Join(retErr, p.release(cleanup)) }()
		scope.format = carrier.Of(materialized.FullStream).Format
		return p.publishSnapshotRoot(ctx, identity, scope, materialized)
	}
	if err := p.enter("snapshot:" + identity); err != nil {
		return "", "", err
	}
	defer p.leave("snapshot:" + identity)
	cfg, err := snapshot.ParseConfig(root.SnapshotConfig)
	if err != nil {
		return "", "", fmt.Errorf("unsupported snapshot format/version: %w", err)
	}
	canonical, err := snapshot.MarshalConfig(cfg)
	if err != nil || string(canonical) != string(root.SnapshotConfig) {
		if err != nil {
			return "", "", err
		}
		return "", "", errors.New("snapshot.cfg is not canonically encoded")
	}
	if scope.liveAccess == nil {
		needed := strings.HasPrefix(cfg.SandboxRef, "live://")
		for _, raw := range cfg.FromRefs {
			needed = needed || strings.HasPrefix(raw, "live://")
		}
		if needed {
			access, closer, err := p.storage.OpenCheckpointLiveAccess(ctx, scope.relativeDir)
			if err != nil {
				return "", "", err
			}
			scope.liveAccess = access
			if closer != nil {
				if p.live != nil {
					p.live.retain(closer.Close)
				} else {
					defer func() { retErr = errors.Join(retErr, closer.Close()) }()
				}
			}
		}
	}
	p.original(cfg.SandboxRef, scope)
	for _, raw := range cfg.FromRefs {
		p.original(raw, scope)
	}
	publishedMemory := make([]string, len(cfg.FromRefs))
	for i := len(cfg.FromRefs) - 1; i >= 0; i-- {
		published, err := p.publishMemoryLayer(ctx, cfg.FromRefs[i], scope)
		if err != nil {
			return "", "", fmt.Errorf("publish Snapshot from_refs[%d]: %w", i, err)
		}
		publishedMemory[i] = published
	}
	cfg.FromRefs = publishedMemory
	sandboxStream, sandboxScope, err := p.open(ctx, cfg.SandboxRef, scope)
	if err != nil {
		return "", "", fmt.Errorf("publish Snapshot sandbox_ref: %w", err)
	}
	sandboxRoot, err := sandboxfile.Open(ctx, sandboxStream)
	if err != nil {
		return "", "", err
	}
	portable, keep, err := p.keepPortable(ctx, cfg.SandboxRef, scope)
	if err != nil {
		return "", "", errors.Join(err, sandboxRoot.Close())
	}
	if keep && sandboxRoot.Checkpoint == nil {
		if err := errors.Join(p.retainedSandboxGroup(ctx, sandboxRoot.Portable, sandboxScope), sandboxRoot.Close()); err != nil {
			return "", "", err
		}
		cfg.SandboxRef = portable
	} else {
		cfg.SandboxRef, err = p.publishSandboxRoot(ctx, cfg.SandboxRef, sandboxScope, sandboxRoot)
		if err != nil {
			return "", "", err
		}
	}
	newConfig, err := snapshot.MarshalConfig(cfg)
	if err != nil {
		return "", "", err
	}
	source, err := snapshotfile.BuildSourceWithDirty(root.Memory, root.ConfigJSON, root.StateJSON, newConfig, root.MemoryDirty)
	if err != nil {
		return "", "", err
	}
	p.report.snapshotRefs = append([]string{}, cfg.FromRefs...)
	if p.live != nil && string(newConfig) == string(root.SnapshotConfig) {
		if portable, keep, err := p.keepPortable(ctx, identity, scope); err != nil {
			return "", "", err
		} else if keep {
			return portable, cfg.SandboxRef, nil
		}
	}
	ref, err = p.put(ctx, RoleSnapshot, source, scope.format, scope.live)
	return ref, cfg.SandboxRef, err
}

func (p *Publisher) publishDisk(ctx context.Context, raw string, scope publishScope, use rewriteUse) (ref string, retErr error) {
	p.original(raw, scope)
	if portable, ok, err := p.keepPortable(ctx, raw, scope); err != nil {
		return "", err
	} else if ok {
		return portable, nil
	}
	key := scopeKey(scope, fmt.Sprintf("%d\x00%s", use, raw))
	p.memoMu.Lock()
	cached := p.diskMemo[key]
	p.memoMu.Unlock()
	if cached != "" {
		return cached, nil
	}
	stream, child, err := p.open(ctx, raw, scope)
	if err != nil {
		return "", err
	}
	payload := stream
	if use != rewritePureDisk {
		parsed, parseErr := manifest.ParseRef(raw)
		requireSandbox := parseErr == nil && parsed.Scheme == manifest.RefSchemeFile && filepath.Ext(parsed.Path) == ".sandbox"
		payload, _, err = sandboxfile.PayloadIfSandbox(ctx, stream, requireSandbox)
		if err != nil {
			return "", err
		}
	}
	role := RoleOverlay
	if use == rewriteImage {
		image, imageErr := sandboxfile.OpenEROFSArtifact(ctx, payload)
		if imageErr != nil {
			return "", imageErr
		}
		// Root images remain flattened EROFS artifacts. Block consumers narrow
		// them to Payload; publication retains config.json for image defaults.
		payload = image.FullStream
		role = RoleImage
	}
	defer func() {
		retErr = errors.Join(retErr, payload.Close())
		if retErr == nil {
			p.memoMu.Lock()
			p.diskMemo[key] = ref
			p.memoMu.Unlock()
		}
	}()
	return p.put(ctx, role, payload, child.format, child.live)
}

func (p *Publisher) publishMemoryLayer(ctx context.Context, raw string, scope publishScope) (ref string, retErr error) {
	p.original(raw, scope)
	var stream fetch.Stream
	var child publishScope
	if portable, ok, err := p.keepPortable(ctx, raw, scope); err != nil {
		return "", err
	} else if ok {
		// A selected local descriptor still requires materialization even if
		// its file was reached through a named location. Opaque external refs
		// keep their existing availability and access semantics.
		stream, child, err = p.selectedLocalMemoryCheckpoint(ctx, raw, scope)
		if err != nil {
			return "", err
		}
		if stream == nil {
			return portable, nil
		}
	}
	key := scopeKey(scope, raw)
	p.memoMu.Lock()
	cached := p.memoryMemo[key]
	p.memoMu.Unlock()
	if cached != "" {
		if stream != nil {
			if err := stream.Close(); err != nil {
				return "", err
			}
		}
		return cached, nil
	}
	if stream == nil {
		var err error
		stream, child, err = p.open(ctx, raw, scope)
		if err != nil {
			return "", err
		}
	}
	root, err := p.openSnapshot(ctx, stream, child)
	if err != nil {
		return "", err
	}
	defer func() {
		retErr = errors.Join(retErr, p.release(root.Close))
		if retErr == nil {
			p.memoMu.Lock()
			p.memoryMemo[key] = ref
			p.memoMu.Unlock()
		}
	}()
	cfg, err := snapshot.ParseConfig(root.SnapshotConfig)
	if err != nil {
		return "", fmt.Errorf("unsupported snapshot format/version: %w", err)
	}
	canonical, err := snapshot.MarshalConfig(cfg)
	if err != nil || string(canonical) != string(root.SnapshotConfig) {
		if err != nil {
			return "", err
		}
		return "", errors.New("memory Snapshot snapshot.cfg is not canonical")
	}
	if root.LocalCheckpoint != nil {
		// A memory lower is one logical reference position. Preserve its
		// visible values and dirty union without exposing internal W/H as
		// extra entries in the caller's bounded external parent list.
		portable, err := PortableMemoryLayer(ctx, root)
		if err != nil {
			return "", err
		}
		id := child.live
		if p.live != nil {
			id = liveMemoryIdentity(root)
		}
		ref, err := p.put(ctx, RoleSnapshot, portable, carrier.Of(portable).Format, id)
		return ref, err
	}
	ref, err = p.put(ctx, RoleSnapshot, root.FullStream, child.format, child.live)
	return ref, err
}

func (p *Publisher) open(ctx context.Context, raw string, scope publishScope) (fetch.Stream, publishScope, error) {
	if path := p.sourcePaths[raw]; path != "" {
		ref, err := manifest.ParseRef(raw)
		if err != nil {
			return nil, scope, err
		}
		ref.Path = path
		raw = ref.String()
	}
	if source := p.frozenSources[raw]; source != nil {
		scope.format = source.(*preparedFrozenSource).format
		scope.live = liveSourceIdentity(source.(*preparedFrozenSource).Source)
		return source, scope, nil
	}
	ref, err := manifest.ParseRef(raw)
	if err != nil {
		return nil, scope, err
	}
	switch ref.Scheme {
	case manifest.RefSchemeLive:
		access := scope.liveAccess
		if access == nil {
			access = p.storage
		}
		stream, child, err := access.OpenLive(ctx, ref)
		if err != nil {
			return nil, scope, err
		}
		identity, err := child.liveIdentityFor(ref)
		if err != nil {
			stream.Close()
			return nil, scope, err
		}
		if scope.live.SandboxID != "" {
			identity.SandboxID = scope.live.SandboxID
			identity.CheckpointID = scope.live.CheckpointID
		}
		scope.liveAccess, scope.live, scope.format = child, identity, ""
		if p.live != nil {
			p.live.retain(stream.Close)
			return &liveFrozenSource{Source: stream, identity: identity}, scope, nil
		}
		return stream, scope, nil
	case manifest.RefSchemeManifest:
		fetcher := scope.fetcher
		if fetcher == nil {
			fetcher = p.storage.Fetcher()
		}
		if fetcher == nil {
			return nil, scope, errors.New("manifest artifact requires manifest configuration")
		}
		key, err := manifest.ParseKeyRef(ref.Path)
		if err != nil {
			return nil, scope, err
		}
		child := scope
		child.format = ""
		child.live = liveIdentity{Anchor: "manifest/" + ref.Path}
		stream, err := readretry.Open(ctx, func() (fetch.Stream, error) {
			if local, ok := fetcher.(*manifestbundle.ManifestFetcher); ok {
				selected, err := local.SelectManifest(ctx, key)
				if err != nil {
					return nil, err
				}
				scope.rememberSelection(raw, selected)
				if selected.Reader != nil {
					child.format = "bundle"
				}
				if selected.Reader != nil && selected.Ref != "" {
					carrier, err := manifest.ParseBaseRef(selected.Ref)
					if err != nil {
						return nil, err
					}
					path, err := p.locations.ResolveFile(carrier, scope.relativeDir)
					if err != nil {
						return nil, err
					}
					path, err = filepath.EvalSymlinks(path)
					if err != nil {
						return nil, err
					}
					child.relativeDir = filepath.Dir(path)
				}
				if p.live != nil && selected.Reader != nil && selected.Reader != scope.current {
					if selected.Ref == "" {
						return nil, errors.New("Live Bundle member has no protected carrier")
					}
					bound, err := manifest.ParseBaseRef(selected.Ref)
					if err != nil {
						return nil, err
					}
					bound.DigestScheme, bound.Digest = "manifest", manifest.HexKey(key)
					opened, next, err := p.open(ctx, bound.String(), scope)
					child = next
					return opened, err
				}
				selectedStream, err := selected.OpenManifest(ctx, key)
				if err != nil {
					return nil, err
				}
				if selected.Reader != nil {
					selectedStream = carrier.Stream(selectedStream, carrier.Info{Format: "bundle", Exact: &carrier.ExactManifest{Reader: selected.Reader, Key: key}})
				}
				return selectedStream, nil
			}
			return fetcher.OpenManifest(ctx, key)
		})
		if err == nil && p.live != nil {
			p.live.retain(stream.Close)
			stream = &liveFrozenSource{Source: stream, identity: child.live}
		}
		return stream, child, err
	case manifest.RefSchemeFile:
		path, err := p.locations.ResolveFile(ref, scope.relativeDir)
		if err != nil {
			return nil, scope, err
		}
		if !filepath.IsAbs(path) {
			path, err = filepath.Abs(path)
			if err != nil {
				return nil, scope, err
			}
		}
		// The opener verifies the original mapped path before following aliases.
		// Only files registered by this materialization use local policy.
		var opened *OpenedFile
		var pin *liveFilePin
		if p.live != nil {
			opened, pin, err = p.openLiveFile(ctx, path, ref)
		} else {
			opened, err = p.storage.openFile(ctx, path, ref, p.locations, p.transientLocations[ref.Location])
		}
		if err != nil {
			return nil, scope, err
		}
		child := scope
		child.relativeDir = filepath.Dir(opened.ResolvedPath())
		child.format = "local"
		if _, bundle := opened.RootManifestKey(); bundle {
			child.format = "bundle"
			child.fetcher = opened.ScopedFetcher()
			child.carrier = scopedRef(raw, scope)
			child.current = opened.BundleReader()
			child.bindings = make(map[string]string)
			child.unbound = make(map[string]bool)
		}
		if p.live != nil {
			stream := p.retainLiveOpened(opened, pin)
			child.live = liveSourceIdentity(stream)
			return stream, child, nil
		}
		return opened, child, nil
	default:
		return nil, scope, fmt.Errorf("unsupported artifact ref scheme %q", ref.Scheme)
	}
}

func (p *Publisher) normalizeRoot(input string) (string, publishScope, error) {
	if strings.TrimSpace(input) == "" {
		return "", publishScope{}, errors.New("publish: input is required")
	}
	if strings.HasPrefix(input, "file://") || strings.HasPrefix(input, "manifest://") || strings.HasPrefix(input, "live://") {
		ref, err := manifest.ParseRef(input)
		return ref.String(), publishScope{fetcher: p.storage.Fetcher(), relativeDir: p.sourceDirectory, bindings: make(map[string]string), unbound: make(map[string]bool)}, err
	}
	if p.sourceDirectory != "" && !filepath.IsAbs(input) {
		input = filepath.Join(p.sourceDirectory, input)
	}
	path, err := filepath.Abs(input)
	if err != nil {
		return "", publishScope{}, err
	}
	return (manifest.Ref{Scheme: manifest.RefSchemeFile, Path: path}).String(), publishScope{fetcher: p.storage.Fetcher(), relativeDir: filepath.Dir(path)}, nil
}

type portableDiskDependency struct {
	raw string
	use rewriteUse
}

func portableDiskRefs(cfg *config.PortableSandboxConfig) []portableDiskDependency {
	var refs []portableDiskDependency
	appendOne := func(raw string, use rewriteUse) {
		if raw != "" && raw != "self" {
			refs = append(refs, portableDiskDependency{raw: raw, use: use})
		}
	}
	appendRoot := func(root *config.PortableRootConfig, use rewriteUse) {
		baseUse := use
		if root.Overlay != nil {
			baseUse = rewriteImage
		}
		appendOne(root.Base, baseUse)
		for _, raw := range root.BaseFromRefs {
			appendOne(raw, use)
		}
		if root.Overlay != nil {
			appendOne(root.Overlay.Base, use)
			for _, raw := range root.Overlay.BaseFromRefs {
				appendOne(raw, use)
			}
		}
	}
	appendRoot(&cfg.Boot.Root, rewriteDisk)
	for i := range cfg.Boot.Disks {
		disk := &cfg.Boot.Disks[i]
		appendRoot(&disk.PortableRootConfig, diskLayerUse(disk.PureBlock))
	}
	return refs
}

func (p *Publisher) enter(key string) error {
	if _, exists := p.visiting[key]; exists {
		return fmt.Errorf("publish graph cycle at %s", key)
	}
	p.visiting[key] = struct{}{}
	return nil
}

func (p *Publisher) leave(key string) { delete(p.visiting, key) }

func scopeKey(scope publishScope, raw string) string {
	return scope.relativeDir + "\x00" + scope.carrier + "\x00" + raw
}

func portablePublishRef(raw string) (string, bool, error) {
	ref, err := manifest.ParseRef(raw)
	if err != nil {
		return "", false, err
	}
	if !ref.Portable() {
		return "", false, nil
	}
	return ref.String(), true, nil
}

func ensurePublishDirectory(path string) error {
	if err := os.MkdirAll(path, 0o755); err != nil {
		return fmt.Errorf("create publish location: %w", err)
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return errors.New("publish location must be a real directory, not a symlink or non-directory")
	}
	return nil
}
