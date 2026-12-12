package artifact

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

// EndedCaptureRequest selects an exact parent-owned last state. It never
// substitutes a checkpoint, resets a disk, or opens a writable backend.
type EndedCaptureRequest struct {
	Directory    string
	RunID        string
	Run          *CurrentRun
	DiskName     string
	RefLocations config.RefLocations
	Target       LocalCaptureTarget
}
type EndedCaptureResult struct {
	Sandbox CaptureReport
	Disk    *DiskCaptureResult
}

func (s *ProcessStorage) ExportEnded(ctx context.Context, req EndedCaptureRequest) (out EndedCaptureResult, retErr error) {
	if req.RunID == "" || !filepath.IsAbs(req.Directory) {
		return out, errors.New("ended export requires state directory and exact run ID")
	}
	if !filepath.IsAbs(req.Target.Directory) || (req.Target.Mode != "" && req.Target.Mode != "local" && req.Target.Mode != "bundle") {
		return out, errors.New("ended export requires absolute output and local or bundle mode")
	}
	var set CurrentDiskSet
	raw, err := readCurrentJSON(filepath.Join(req.Directory, currentDisksName), &set)
	if err != nil {
		return out, err
	}
	if set.Run.RunID != req.RunID || req.Run != nil && *req.Run != set.Run {
		return out, errors.New("ended run identity mismatch")
	}
	owner, err := diffstore.LockExistingDirectory(req.Directory)
	if err != nil {
		return out, err
	}
	defer func() { retErr = errors.Join(retErr, owner.Close()) }()
	var locked CurrentDiskSet
	again, err := readCurrentJSON(filepath.Join(owner.Directory, currentDisksName), &locked)
	if err != nil || !bytes.Equal(raw, again) || set.DirectoryID != owner.Identity {
		return out, errors.New("retained state changed during admission")
	}
	if err := checkpoint.CheckRunOwnership(req.Directory, req.RunID); err != nil {
		return out, err
	}
	cfg, err := set.validate()
	if err != nil {
		return out, err
	}
	locations := maps.Clone(set.Locations)
	if locations == nil {
		locations = config.RefLocations{}
	}
	for name, path := range req.RefLocations {
		if old, ok := locations[name]; ok && old != path {
			return out, fmt.Errorf("ended location %s conflicts with retained binding", name)
		}
		locations[name] = path
	}
	selected := -1
	if req.DiskName != "" {
		for i, d := range cfg.Boot.Disks {
			if d.Name == req.DiskName {
				selected = i + 1
				if d.Unbound() {
					return out, ErrDiskUnbound
				}
				if d.Overlay != nil {
					return out, ErrDiskLayout
				}
				break
			}
		}
		if selected < 0 {
			return out, ErrDiskNotFound
		}
	}
	// Validate only selected immutable dependencies; topology and writer bindings
	// have already been checked for the complete retained description.
	deps := portableDiskRefs(cfg)
	if selected >= 0 {
		one := &config.PortableSandboxConfig{Boot: config.PortableBootConfig{Disks: []config.PortableDiskConfig{cfg.Boot.Disks[selected-1]}}}
		deps = portableDiskRefs(one)
	}
	for _, dep := range deps {
		found := false
		for _, saved := range set.Dependencies {
			if saved.Ref != dep.raw {
				continue
			}
			found = true
			if saved.Path != "" {
				id, e := currentFileIdentity(saved.Path)
				if e != nil || id != saved.Identity {
					return out, fmt.Errorf("retained dependency changed: %s", dep.raw)
				}
			}
		}
		if !found {
			return out, errors.New("retained dependency description incomplete")
		}
	}
	var key *[32]byte
	if s.LocalCodec() != nil {
		k, e := s.CustomerKeyFunc()()
		if e != nil {
			return out, e
		}
		defer clear(k[:])
		key = &k
	}
	views := make([]fetch.Stream, len(set.Disks))
	defer func() {
		for _, v := range views {
			if v != nil {
				retErr = errors.Join(retErr, v.Close())
			}
		}
	}()
	for i, d := range set.Disks {
		if d.DiffID == "" && d.File == "" || selected >= 0 && i != selected {
			continue
		}
		path := filepath.Join(owner.Directory, "diffs", d.DiffID+".diff")
		if d.Format == "single" {
			path = filepath.Join(owner.Directory, d.File)
		}
		if d.Format == "single" {
			identity, e := currentFileIdentity(path)
			if e != nil || d.Identity == "" || identity != d.Identity {
				return out, errors.New("ordinary retained writer missing or changed")
			}
		}
		v, e := diffstore.OpenEndedView(ctx, path, d.Format != "single", diffstore.Options{DiffID: d.DiffID, BaseID: d.BaseID, LogicalSize: d.Capacity, Key: key, RequireEncryption: s.LocalRequired()})
		if e != nil {
			return out, e
		}
		views[i] = v
	}
	if selected >= 0 {
		disk, e := s.CaptureDisk(ctx, DiskCaptureSource{Upper: views[selected], Disk: cfg.Boot.Disks[selected-1], Directory: owner.Directory, RefLocations: locations}, req.Target)
		if e != nil {
			return out, e
		}
		out.Disk = &disk
		return out, nil
	}
	// Reuse dependency resolution on the locked final state, but commit the
	// ordinary E through the same local receiver as an online export.
	sink, err := s.newLocalCaptureSink(ctx, req.Target, set.Run.SandboxID)
	if err != nil {
		return out, err
	}
	defer func() { retErr = errors.Join(retErr, sink.Close()) }()
	dependencies, err := NewDirectoryPublisher(s, req.Target.Directory, locations, nil)
	if err != nil {
		return out, err
	}
	defer func() { retErr = errors.Join(retErr, dependencies.Close()) }()
	dependencies, err = dependencies.WithMode(req.Target.Mode)
	if err != nil {
		return out, err
	}
	p := newPublisher(s, locations, endedSandboxSink{ArtifactSink: sink, inherited: dependencies}, nil).operation()
	scope := publishScope{relativeDir: owner.Directory, fetcher: s.Fetcher()}
	cfg, err = cfg.Clone()
	if err != nil {
		return out, err
	}
	refs := make([]string, len(cfg.Boot.Disks))
	for i := range refs {
		if views[i+1] != nil {
			source := views[i+1]
			disk := cfg.Boot.Disks[i]
			if disk.PureBlock && len(disk.BaseFromRefs) == config.MaxPortableLayerRefs {
				full, e := p.checkpointFullDisk(ctx, scope, disk, source)
				if e != nil {
					return out, e
				}
				defer func() { retErr = errors.Join(retErr, full.Close()) }()
				source = full
				cfg.Boot.Disks[i].PortableRootConfig = config.PortableRootConfig{}
			}
			refs[i], err = p.registerFrozenSource(ctx, RoleOverlay, source)
			if err != nil {
				return out, err
			}
		}
	}
	materialized, err := cfg.MaterializedCheckpoint(refs)
	if err != nil {
		return out, err
	}
	runtime, err := config.MarshalPortableSandboxConfig(materialized)
	if err != nil {
		return out, err
	}
	source, err := sandboxfile.BuildSourceContext(ctx, views[0], nil, runtime)
	if err != nil {
		return out, err
	}
	root, err := sandboxfile.Open(ctx, borrowedMemorySource{source})
	if err != nil {
		return out, err
	}
	ref, err := p.publishSandboxRoot(ctx, "", scope, root)
	if err != nil {
		return out, err
	}
	out.Sandbox = CaptureReport{SandboxRef: ref, RemovedRefs: []string{}}
	return out, out.Sandbox.ValidateCapture(RoleSandbox)
}

// endedSandboxSink commits new streams through the ordinary capture receiver.
// Existing leaves use independent directory publication through Publisher.put.
type endedSandboxSink struct {
	snapshot.ArtifactSink
	inherited *Publisher
}

func (s endedSandboxSink) Put(ctx context.Context, role LogicalRole, src sparse.Source) (string, error) {
	switch role {
	case RoleImage:
		ref, _, err := s.AbsorbImageSource(ctx, src)
		return ref, err
	case RoleOverlay:
		ref, _, err := s.AbsorbOverlaySource(ctx, src)
		return ref, err
	case RoleSandbox:
		ref, path, err := s.AbsorbSandbox(ctx, src)
		if err != nil {
			return "", err
		}
		if err := s.CommitSandbox(ctx, ref, path); err != nil {
			return "", err
		}
		committed, _, err := snapshot.CommittedArtifactRef(s.ArtifactSink, ref, path)
		return committed, err
	default:
		return "", fmt.Errorf("ended export: unexpected artifact role %q", role)
	}
}
