package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"strings"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

// A selected disk can retain Live parents in its source directory without the
// caller already holding a runtime storage view. Open only that exact binding
// record and retain it before acquiring any of its dependent readers.
func (p *Publisher) liveDiskAccess(ctx context.Context, scope publishScope, refs ...string) (publishScope, io.Closer, error) {
	if scope.liveAccess != nil {
		return scope, nil, nil
	}
	for _, ref := range refs {
		if !strings.HasPrefix(ref, "live://") {
			continue
		}
		access, closer, err := p.storage.OpenCheckpointLiveAccess(ctx, scope.relativeDir)
		if err != nil {
			return scope, nil, err
		}
		scope.liveAccess = access
		if closer != nil && p.live != nil {
			p.live.retain(closer.Close)
			return scope, nil, nil
		}
		return scope, closer, nil
	}
	return scope, nil, nil
}

func liveCompositeIdentity(layers []savedDiskLayer) (liveIdentity, error) {
	ids := make([]string, len(layers))
	for i, layer := range layers {
		ids[i] = layer.live.Anchor
		if layer.portable != "" {
			ids[i] = layer.portable
		}
		if ids[i] == "" {
			return liveIdentity{}, fmt.Errorf("disk layer %d: 缺少稳定冻结身份，不能 Live 发布", i)
		}
	}
	raw, _ := json.Marshal(ids)
	id := layers[0].live
	id.Anchor = "composite/" + string(raw)
	return id, nil
}

func (p *Publisher) planLiveDisk(ctx context.Context, source FrozenPublishSource, plan *LivePlan) error {
	if source.Directory != "" && !filepath.IsAbs(source.Directory) {
		return errors.New("Live source directory must be absolute")
	}
	if (source.Reference != "") == (source.Disk != nil) {
		return errors.New("Live disk publication requires one frozen source")
	}
	if source.Disk != nil && source.DiskName != "" {
		return errors.New("DiskV1 already selects its disk")
	}
	p = p.operation()
	p.sourceDirectory = source.Directory
	var layers []savedDiskLayer
	var err error
	if filepath.Ext(source.Reference) == ".disk-checkpoint" {
		if source.DiskName != "" {
			return errors.New("disk checkpoint already selects its disk")
		}
		path := source.Reference
		if !filepath.IsAbs(path) {
			if source.Directory == "" {
				return errors.New("disk checkpoint requires source directory")
			}
			path = filepath.Join(source.Directory, path)
		}
		layers, err = p.liveDiskCheckpoint(ctx, path)
	} else {
		read := func(cfg *config.PortableSandboxConfig, cp *sandboxfile.Checkpoint, scope publishScope) error {
			layers, err = p.openSavedDisk(ctx, cfg, cp, scope, source.DiskName)
			return err
		}
		if source.Disk != nil {
			disk, e := source.Disk.ResolveCaptured(source.Directory)
			if e != nil {
				return e
			}
			source.DiskName = "disk"
			cfg := &config.PortableSandboxConfig{Boot: config.PortableBootConfig{Disks: []config.PortableDiskConfig{{Name: source.DiskName, PureBlock: true,
				PortableRootConfig: config.PortableRootConfig{Base: disk.Base, BaseFromRefs: disk.BaseFromRefs}}}}}
			if disk.Size != nil {
				cfg.Boot.Disks[0].Binding = &config.SlotBinding{SizeBytes: *disk.Size}
			}
			err = read(cfg, nil, publishScope{fetcher: p.storage.Fetcher(), relativeDir: source.Directory, bindings: make(map[string]string), unbound: make(map[string]bool)})
		} else {
			if source.DiskName == "" {
				return errors.New("Live disk selection requires a disk name")
			}
			err = p.withDiskTable(ctx, diskPublishInput{SourceRef: source.Reference, SourceDir: source.Directory}, read)
		}
	}
	if err != nil {
		return err
	}
	p.live.retain(func() error { return closeDiskLayers(layers) })
	size := int64(layers[0].size)
	if err := diffstore.ValidateWritableSize(size); err != nil {
		return err
	}
	refs := make([]string, len(layers))
	for i, layer := range layers {
		refs[i] = layer.portable
		if refs[i] == "" {
			refs[i], err = p.put(ctx, RoleOverlay, layer.Stream, layer.format, layer.live)
			if err != nil {
				return err
			}
		}
	}
	disk := DiskV1{Kind: "disk", Version: 1, Size: &size, Base: refs[0], BaseFromRefs: refs[1:]}
	diskRefs, err := canonicalReferences(refs)
	if err != nil {
		return err
	}
	var before []string
	for _, item := range p.report.before {
		if ref, known := knownScopedRef(item.raw, item.scope); known {
			before = append(before, ref)
		}
	}
	removed, err := referenceDifference(before, diskRefs)
	if err != nil {
		return err
	}
	report, err := (DiskExportResult{Disk: disk, DiskRefs: diskRefs, RemovedRefs: removed}).Report()
	if err != nil {
		return err
	}
	plan.Disk = &disk
	plan.DiskReport, err = NewLiveDiskReport(report, p.live.inventory())
	return err
}

func (p *Publisher) liveDiskCheckpoint(ctx context.Context, path string) (_ []savedDiskLayer, retErr error) {
	guard, err := LockCheckpointSources(ctx, filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	defer func() { retErr = errors.Join(retErr, guard.Close()) }()
	d, err := ReadDiskCheckpoint(path)
	if err != nil {
		return nil, err
	}
	if d.Generation == "" {
		return nil, fmt.Errorf("checkpoint %s: 缺少稳定冻结身份，不能 Live 发布", d.CheckpointID)
	}
	locations := maps.Clone(d.Locations)
	if locations == nil {
		locations = config.RefLocations{}
	}
	for name, path := range p.locations {
		if old, ok := locations[name]; ok && old != path {
			return nil, fmt.Errorf("checkpoint location %s conflicts with saved binding", name)
		}
		locations[name] = path
	}
	p.locations = locations
	top, err := p.storage.openCheckpointVersion(ctx, filepath.Dir(path), d.CheckpointID, d.DiffID)
	if err != nil {
		return nil, err
	}
	p.live.retain(top.Close)
	if top.Info().BaseID != d.BaseID || int64(top.Size()) != d.Capacity {
		return nil, errors.New("disk checkpoint fixed view mismatch")
	}
	// The fixed view now owns an independent version pin. No graph traversal,
	// network I/O or ready output runs under the source-directory lock.
	if err := guard.Close(); err != nil {
		return nil, err
	}
	id := liveDiffIdentity(d.Generation, d.CheckpointID, top)
	id.SandboxID = d.SandboxID
	return p.openDiskLayers(ctx, d.Disk, publishScope{relativeDir: filepath.Dir(path), fetcher: p.storage.Fetcher()}, &liveFrozenSource{Source: top, identity: id})
}
