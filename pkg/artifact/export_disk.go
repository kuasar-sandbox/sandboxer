package artifact

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"strings"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/internal/readretry"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

var (
	ErrDiskNotFound = errors.New("data disk not found")
	ErrDiskUnbound  = errors.New("data disk is unbound")
	ErrDiskLayout   = errors.New("disk export requires a single writable filesystem")
)

type diskPublishInput struct {
	Mode                           string
	checkpointPath                 string
	disk                           *DiskV1
	SourceRef, SourceDir, DiskName string
	RefLocations                   config.RefLocations
	Target                         PublicationTarget
}

type savedDiskLayer struct {
	fetch.Stream
	live liveIdentity
	// Close imported bindings only after every selected layer reader closes.
	liveAccess io.Closer
	// Published pure block layers need no open unless capacity must be read or
	// the complete view must be compacted. A retained layer may have no Stream.
	portable string
	format   string // inherited file carrier; empty for a newly materialized layer
	size     uint64
}

func (s *ProcessStorage) publishDiskWithReport(ctx context.Context, req diskPublishInput) (DiskExportResult, error) {
	var before []string
	disk, err := s.exportDisk(ctx, req, &before)
	if err != nil {
		return DiskExportResult{}, err
	}
	refs, err := canonicalReferences(append([]string{disk.Base}, disk.BaseFromRefs...))
	if err != nil {
		return DiskExportResult{}, err
	}
	removed, err := referenceDifference(before, refs)
	if err != nil {
		return DiskExportResult{}, err
	}
	return DiskExportResult{Disk: disk, DiskRefs: refs, RemovedRefs: removed}, nil
}

func (s *ProcessStorage) exportDisk(ctx context.Context, req diskPublishInput, before *[]string) (out DiskV1, retErr error) {
	if _, err := (ctl.Request{Mode: req.Mode}).SnapshotMode(); err != nil {
		return out, err
	}
	if req.disk == nil && req.checkpointPath == "" && (req.SourceRef == "" || req.DiskName == "") {
		return out, errors.New("disk publication requires a frozen source and selected disk")
	}
	if req.disk != nil && (req.SourceRef != "" || req.DiskName != "") {
		return out, errors.New("DiskV1 cannot be combined with another source")
	}
	if err := req.Target.validate(); err != nil {
		return out, err
	}
	if name := req.Target.Location; name != "" {
		directory := req.Target.Directory
		if previous, ok := req.RefLocations[name]; ok && previous != directory {
			return out, fmt.Errorf("publish target ref location %q conflicts with input", name)
		}
		req.RefLocations = maps.Clone(req.RefLocations)
		if req.RefLocations == nil {
			req.RefLocations = config.RefLocations{}
		}
		req.RefLocations[name] = directory
	}
	if req.SourceDir != "" && !filepath.IsAbs(req.SourceDir) {
		return out, errors.New("source directory must be absolute")
	}
	if req.checkpointPath != "" {
		return s.publishDiskCheckpoint(ctx, req.checkpointPath, req, before)
	}
	p := newPublisher(s, req.RefLocations, nil, nil)
	if before != nil {
		p.report = &publicationReport{}
	}
	read := func(cfg *config.PortableSandboxConfig, cp *sandboxfile.Checkpoint, scope publishScope) error {
		layers, e := p.openSavedDisk(ctx, cfg, cp, scope, req.DiskName)
		if e != nil {
			return e
		}
		out, e = s.publishSavedDisk(ctx, req, layers)
		if e == nil && before != nil {
			for _, item := range p.report.before {
				if ref, known := knownScopedRef(item.raw, item.scope); known {
					*before = append(*before, ref)
				}
			}
		}
		return e
	}
	var err error
	if req.disk != nil {
		disk, e := req.disk.ResolveCaptured(req.SourceDir)
		if e != nil {
			return out, e
		}
		name := "disk"
		cfg := &config.PortableSandboxConfig{Boot: config.PortableBootConfig{Disks: []config.PortableDiskConfig{{
			Name: name, PureBlock: true, PortableRootConfig: config.PortableRootConfig{Base: disk.Base, BaseFromRefs: disk.BaseFromRefs},
		}}}}
		if disk.Size != nil {
			cfg.Boot.Disks[0].Binding = &config.SlotBinding{SizeBytes: *disk.Size}
		}
		req.DiskName = name
		err = read(cfg, nil, publishScope{fetcher: s.Fetcher(), relativeDir: req.SourceDir, bindings: make(map[string]string), unbound: make(map[string]bool)})
	} else {
		err = p.withDiskTable(ctx, req, read)
	}
	if err != nil {
		return DiskV1{}, err
	}
	return out, nil
}

func (p *Publisher) withDiskTable(ctx context.Context, req diskPublishInput, read func(*config.PortableSandboxConfig, *sandboxfile.Checkpoint, publishScope) error) (retErr error) {
	if !strings.Contains(req.SourceRef, "://") && !filepath.IsAbs(req.SourceRef) {
		return errors.New("source path must be absolute; use a file reference with source directory for relative artifacts")
	}
	raw, scope, err := p.normalizeRoot(req.SourceRef)
	if err != nil {
		return err
	}
	ref, err := manifest.ParseRef(raw)
	if err != nil {
		return err
	}
	if ref.Scheme == manifest.RefSchemeFile && !filepath.IsAbs(ref.Path) && ref.Location == "" && req.SourceDir == "" {
		return errors.New("relative source file ref requires source directory")
	}
	if req.SourceDir != "" {
		scope.relativeDir = req.SourceDir
	}
	// A borrowed Bundle can select a named parent even when its own carrier
	// has no path. Keep that selection for the shared publication ref policy.
	scope.bindings = make(map[string]string)
	scope.unbound = make(map[string]bool)
	root, scope, err := p.open(ctx, raw, scope)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, root.Close()) }()
	cfg, cp, sandboxErr := sandboxfile.ReadDiskTable(ctx, root)
	if sandboxErr != nil {
		if readretry.IsTerminal(sandboxErr) {
			return sandboxErr
		}
		metadata, e := snapshotfile.ReadConfig(ctx, root)
		if e != nil {
			return fmt.Errorf("read disk export source E or S: %w", errors.Join(sandboxErr, e))
		}
		sc, e := snapshot.ParseConfig(metadata)
		if e != nil {
			return e
		}
		canonical, e := snapshot.MarshalConfig(sc)
		if e != nil || !bytes.Equal(canonical, metadata) {
			return errors.New("disk export: noncanonical snapshot configuration")
		}
		var access io.Closer
		scope, access, e = p.liveDiskAccess(ctx, scope, sc.SandboxRef)
		if e != nil {
			return e
		}
		if access != nil {
			defer func() { retErr = errors.Join(retErr, access.Close()) }()
		}
		paired, child, e := p.open(ctx, sc.SandboxRef, scope)
		if e != nil {
			return e
		}
		defer func() { retErr = errors.Join(retErr, paired.Close()) }()
		scope = child
		cfg, cp, err = sandboxfile.ReadDiskTable(ctx, paired)
		if err != nil {
			return err
		}
	}
	return read(cfg, cp, scope)
}

func closeDiskLayers(layers []savedDiskLayer) error {
	var err error
	for _, l := range layers {
		if l.Stream != nil {
			err = errors.Join(err, l.Close())
		}
	}
	for _, l := range layers {
		if l.liveAccess != nil {
			err = errors.Join(err, l.liveAccess.Close())
		}
	}
	return err
}

func (p *Publisher) openSavedDisk(ctx context.Context, cfg *config.PortableSandboxConfig, cp *sandboxfile.Checkpoint, scope publishScope, name string) ([]savedDiskLayer, error) {
	index := slices.IndexFunc(cfg.Boot.Disks, func(d config.PortableDiskConfig) bool { return d.Name == name })
	if index < 0 {
		return nil, fmt.Errorf("%w: %s", ErrDiskNotFound, name)
	}
	disk := cfg.Boot.Disks[index]
	if disk.Unbound() {
		return nil, ErrDiskUnbound
	}
	if disk.Overlay != nil {
		return nil, fmt.Errorf("%w: %s", ErrDiskLayout, name)
	}
	var upper fetch.Stream
	if cp != nil {
		if p.live != nil && cp.Generation == "" {
			return nil, fmt.Errorf("checkpoint %s: 缺少稳定冻结身份，不能 Live 发布", cp.CheckpointID)
		}
		// Older checkpoints permit a different ordering from boot.disks[].
		j := slices.IndexFunc(cp.Disks, func(cd sandboxfile.CheckpointNamedDisk) bool { return cd.Name == disk.Name })
		if j < 0 {
			return nil, errors.New("checkpoint data disk missing")
		}
		cd := cp.Disks[j]
		if cd.DiffID == "" {
			return nil, ErrDiskUnbound
		}
		if scope.relativeDir == "" {
			return nil, errors.New("named checkpoint requires local DIFF directory")
		}
		var guard *CheckpointSourceGuard
		if p.live != nil {
			var e error
			guard, e = LockCheckpointSources(ctx, scope.relativeDir)
			if e != nil {
				return nil, e
			}
		}
		pins, e := p.storage.pinDiffCheckpoints(ctx, scope.relativeDir, cp, &cd)
		if guard != nil {
			e = errors.Join(e, guard.Close())
		}
		if e != nil {
			return nil, errors.Join(e, pins.Close())
		}
		view := pins.Disks[name]
		if view.Info().BaseID != DiffCheckpointBaseID(disk.PortableRootConfig) {
			return nil, errors.Join(fmt.Errorf("checkpoint disk %s base binding mismatch", disk.Name), pins.Close())
		}
		upper = &checkpointDiskStream{Source: checkpointExportView{view, ctx}, close: pins.Close}
		if p.live != nil {
			p.live.retain(pins.Close)
			identity := liveDiffIdentity(cp.Generation, cp.CheckpointID, view)
			// At the depth limit whole E and selected-disk must use the same
			// pinned overlay recipe. Its BaseID commits to the ordered parent list.
			if disk.PureBlock && len(disk.BaseFromRefs) == config.MaxPortableLayerRefs {
				// This branch bypasses openDiskLayers. Restore the exact
				// bindings before opening readers so the plan closes them last.
				refs := append([]string{disk.Base}, disk.BaseFromRefs...)
				scope, _, err := p.liveDiskAccess(ctx, scope, refs...)
				if err != nil {
					return nil, err
				}
				full, err := p.checkpointFullDisk(ctx, scope, disk, view)
				if err != nil {
					return nil, err
				}
				return []savedDiskLayer{{Stream: full, size: full.Size(), live: identity}}, nil
			}
			upper = &liveFrozenSource{Source: view, identity: identity}
		}
	}
	return p.openDiskLayers(ctx, disk, scope, upper)
}

// openDiskLayers takes ownership of upper, when present. Count it before
// deciding whether retained parents can stay unopened or must be compacted.
func (p *Publisher) openDiskLayers(ctx context.Context, disk config.PortableDiskConfig, scope publishScope, upper fetch.Stream) (layers []savedDiskLayer, retErr error) {
	var access io.Closer
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, closeDiskLayers(layers))
			if access != nil {
				retErr = errors.Join(retErr, access.Close())
			}
			layers = nil
		} else if access != nil {
			layers[0].liveAccess = access
		}
	}()
	if upper != nil {
		layers = append(layers, savedDiskLayer{Stream: upper, size: upper.Size(), live: liveSourceIdentity(upper)})
	}
	if disk.Base != "" {
		refs := append([]string{disk.Base}, disk.BaseFromRefs...)
		var err error
		scope, access, err = p.liveDiskAccess(ctx, scope, refs...)
		if err != nil {
			return layers, err
		}
		compact := len(layers)+len(refs) > config.MaxPortableLayerRefs+1
		for _, raw := range refs {
			if p.report != nil {
				p.original(raw, scope)
			}
			portable, keep, e := p.keepSavedDiskLayer(ctx, raw, scope)
			if e != nil {
				return layers, e
			}
			if keep && disk.PureBlock && !compact && (len(layers) != 0 || disk.Binding != nil) {
				layer := savedDiskLayer{portable: portable}
				if len(layers) == 0 {
					layer.size = uint64(disk.Binding.SizeBytes)
				}
				layers = append(layers, layer)
				continue
			}
			st, child, e := p.open(ctx, raw, scope)
			if e != nil {
				return layers, e
			}
			ref, _ := manifest.ParseRef(raw)
			layer := savedDiskLayer{Stream: st, format: child.format, live: child.live}
			if keep {
				layer.portable = portable
			}
			if !disk.PureBlock {
				payload, wrapped, e := sandboxfile.PayloadIfSandbox(ctx, st, ref.Scheme == manifest.RefSchemeFile && filepath.Ext(ref.Path) == ".sandbox")
				if e != nil {
					return layers, e
				}
				layer.Stream = payload
				if wrapped {
					// Removing E metadata preserves its existing disk payload and carrier.
					layer.portable = ""
				}
			}
			layer.size = layer.Size()
			layers = append(layers, layer)
			if layer.size > layers[0].size {
				return layers, errors.New("saved parent exceeds captured disk capacity")
			}
		}
	}
	if len(layers) > 0 && disk.Binding != nil && int64(layers[0].size) != disk.Binding.SizeBytes {
		return layers, errors.New("saved disk capacity does not match bound disk")
	}
	if len(layers) == 0 {
		return layers, errors.New("saved disk has no block source")
	}
	if len(layers) > config.MaxPortableLayerRefs+1 {
		identity := liveIdentity{}
		if p.live != nil {
			var err error
			identity, err = liveCompositeIdentity(layers)
			if err != nil {
				return nil, err
			}
		}
		streams := make([]fetch.Stream, len(layers))
		for i, layer := range layers {
			streams[i] = layer.Stream
		}
		// The joined stream owns its children and retains hole/zero semantics.
		layers = []savedDiskLayer{{Stream: carrier.Layered(streams...), size: layers[0].size, live: identity}}
	}
	return layers, nil
}

// keepSavedDiskLayer uses the same provenance selection as E/S publication.
// A Manifest found in a named Bundle becomes that Bundle's located selector;
// one found only in a private or borrowed Bundle must still be materialized.
func (p *Publisher) keepSavedDiskLayer(ctx context.Context, raw string, scope publishScope) (string, bool, error) {
	portable, keep, err := p.keepPortable(ctx, raw, scope)
	if err != nil {
		return "", false, err
	}
	if !keep {
		bound := scopedRef(raw, scope)
		if bound == raw {
			return "", false, nil
		}
		portable, keep, err = p.keepPortable(ctx, bound, scope)
		if err != nil || !keep {
			return "", false, err
		}
	}
	ref, err := manifest.ParseRef(portable)
	if err != nil {
		return "", false, err
	}
	// DiskV1 is an immutable disk definition. An identityless named file must
	// be read and published before its bytes can be retained independently.
	if ref.Scheme == manifest.RefSchemeFile && ref.DigestScheme == "" {
		return "", false, nil
	}
	return portable, true, nil
}

func (s *ProcessStorage) publishSavedDisk(ctx context.Context, req diskPublishInput, layers []savedDiskLayer) (out DiskV1, retErr error) {
	defer func() { retErr = errors.Join(retErr, closeDiskLayers(layers)) }()
	size := int64(layers[0].size)
	if err := diffstore.ValidateWritableSize(size); err != nil {
		return DiskV1{}, err
	}
	refs, err := s.deliverDiskLayers(ctx, req, layers)
	if err != nil {
		return out, err
	}
	return DiskV1{Kind: "disk", Version: 1, Size: &size, Base: refs[0], BaseFromRefs: refs[1:]}, nil
}

func (s *ProcessStorage) deliverDiskLayers(ctx context.Context, req diskPublishInput, layers []savedDiskLayer) (refs []string, retErr error) {
	refs = make([]string, 0, len(layers))
	if req.Target.Kind == PublicationStore {
		var pub *Publisher
		defer func() { retErr = errors.Join(retErr, pub.Close()) }()
		for _, l := range layers {
			ref := l.portable
			if ref == "" {
				var err error
				if pub == nil {
					pub, err = NewManifestPublisher(s, s.ManifestConfig(), req.RefLocations, nil)
					if err != nil {
						return nil, err
					}
				}
				ref, err = pub.put(ctx, RoleOverlay, l.Stream, l.format)
				if err != nil {
					return nil, err
				}
			}
			refs = append(refs, ref)
		}
		return refs, nil
	}
	// Retained parents do not initialize a target, Store admission or encoder.
	refs = make([]string, len(layers))
	var pub *Publisher
	defer func() { retErr = errors.Join(retErr, pub.Close()) }()
	type bundleGroup struct {
		writer  *bundleSourceWriter
		sources []sparse.Source
		indexes []int
	}
	var groups []bundleGroup
	for i, layer := range layers {
		refs[i] = layer.portable
		if layer.portable != "" {
			continue
		}
		if pub == nil {
			var err error
			pub, err = NewPublisher(s, req.Target, req.RefLocations, nil)
			if err != nil {
				return nil, err
			}
			pub, err = pub.WithMode(req.Mode)
			if err != nil {
				return nil, err
			}
		}
		if pub.outputFormat(layer.format) == "bundle" {
			writer, err := pub.bundleWriterForSource(ctx, pub.target.(*locationPublishTarget), layer.Stream)
			if err != nil {
				return nil, err
			}
			group := -1
			for j := range groups {
				if groups[j].writer.admission == writer.admission {
					group = j
					break
				}
			}
			if group < 0 {
				group = len(groups)
				groups = append(groups, bundleGroup{writer: writer})
			}
			groups[group].sources = append(groups[group].sources, layer.Stream)
			groups[group].indexes = append(groups[group].indexes, i)
			continue
		}
		var err error
		refs[i], err = pub.put(ctx, RoleOverlay, layer.Stream, layer.format)
		if err != nil {
			return nil, err
		}
	}
	for _, group := range groups {
		published, err := group.writer.PutDisk(ctx, group.sources)
		if err != nil {
			return nil, err
		}
		for i, position := range group.indexes {
			refs[position] = published[i]
		}
	}
	return refs, nil
}
