package sandbox

import (
	"context"
	"errors"
	"fmt"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

func selectedCaptureDisk(opts RunOptions, disks []SnapDiskRef, name string) (int, error) {
	if opts.PortableConfig == nil || opts.Cfg == nil || len(disks) != len(opts.PortableConfig.Boot.Disks)+1 {
		return 0, errors.New("selected capture requires runtime disk topology")
	}
	for i, d := range opts.PortableConfig.Boot.Disks {
		if d.Name != name {
			continue
		}
		if d.Unbound() {
			return 0, artifact.ErrDiskUnbound
		}
		if d.Overlay != nil {
			return 0, artifact.ErrDiskLayout
		}
		if disks[i+1].Export == nil || disks[i+1].Size <= 0 {
			return 0, errors.New("selected disk has no active view")
		}
		return i + 1, nil
	}
	return 0, fmt.Errorf("%w: %s", artifact.ErrDiskNotFound, name)
}
func prepareSelectedCapture(ctx context.Context, req ctl.Request, opts RunOptions, disks []SnapDiskRef, receiver *artifact.LocalDiskCapture) (func(context.Context) (*snapshot.SandboxOutput, error), []snapshot.DiskDiff, error) {
	i, err := selectedCaptureDisk(opts, disks, req.DiskName)
	if err != nil {
		return nil, nil, err
	}
	disk := opts.PortableConfig.Boot.Disks[i-1]
	parent := ""
	if opts.SourceBinding != nil {
		parent = opts.SourceBinding.RelativeDir
	}
	known := bundleKnownRefPaths(opts)
	// Portable basenames identify immutable bytes; the running host graph owns
	// their physical bindings, which need not share the source E's directory.
	disk.BaseFromRefs = append([]string(nil), disk.BaseFromRefs...)
	if req.CheckpointID == "" {
		fields := []*string{&disk.Base}
		for j := range disk.BaseFromRefs {
			fields = append(fields, &disk.BaseFromRefs[j])
		}
		for _, field := range fields {
			if path := known[*field]; path != "" {
				ref, err := manifest.ParseBaseRef(*field)
				if err != nil {
					return nil, nil, err
				}
				if ref.Scheme == manifest.RefSchemeFile && ref.Location == "" {
					ref.Path = path
					*field = ref.String()
				}
			}
		}
	}
	if req.CheckpointID != "" {
		role := dependencyDiskLayer
		if disk.PureBlock {
			role = dependencyPureBlock
		}
		fields := []*string{&disk.Base}
		for i := range disk.BaseFromRefs {
			fields = append(fields, &disk.BaseFromRefs[i])
		}
		for _, field := range fields {
			if *field == "" {
				continue
			}
			kept, e := preserveNamedCheckpointDependency(ctx, artifactDependency{raw: *field, role: role}, opts, known, req.OutDir)
			if e != nil {
				return nil, nil, e
			}
			*field = kept
		}
	}
	d := disks[i]
	diff := snapshot.DiskDiff{FreezeCheckpoint: d.FreezeCheckpoint, Export: d.Export, SnapshotView: d.SnapshotView, WaitReady: d.WaitReady, WaitMaterialized: d.WaitMaterialized, CheckError: d.CheckError}
	capture := func(ctx context.Context) (*snapshot.SandboxOutput, error) {
		if req.CheckpointID != "" {
			if opts.runtime == nil {
				return nil, errors.New("single-disk checkpoint requires a runtime")
			}
			owner := opts.runtime.checkpointDirectoryOwner()
			if owner == nil {
				return nil, errors.New("single-disk checkpoint requires directory ownership")
			}
			if err := owner.Validate(); err != nil {
				return nil, err
			}
			if err := d.Checkpoint(ctx, req.CheckpointID); err != nil {
				return nil, err
			}
			if err := d.WaitMaterialized(ctx); err != nil {
				return nil, errors.Join(err, d.DeleteCheckpoint(context.Background(), req.CheckpointID))
			}
			path, err := artifact.WriteDiskCheckpointContext(ctx, owner, opts.CurrentRun, opts.SandboxID, req.CheckpointID, d.DiffID, d.Size, disk, opts.RefLocations)
			// Once descriptor publication is attempted, preserve the version even if
			// the filesystem's final response is uncertain.
			if err != nil {
				if errors.Is(err, snapshot.ErrCaptureCommitted) {
					return &snapshot.SandboxOutput{Committed: true, DiskCheckpointPath: path}, err
				}
				return nil, errors.Join(err, d.DeleteCheckpoint(context.Background(), req.CheckpointID))
			}
			return &snapshot.SandboxOutput{Committed: true, DiskCheckpointPath: path}, nil
		}
		view, err := d.Export(ctx)
		if err != nil {
			return nil, err
		}
		defer view.Close()
		result, err := receiver.Capture(ctx, artifact.DiskCaptureSource{Upper: view, Disk: disk, Directory: parent, RefLocations: opts.RefLocations})
		if err != nil {
			return nil, err
		}
		return &snapshot.SandboxOutput{DiskPath: result.Path}, nil
	}
	return capture, []snapshot.DiskDiff{diff}, nil
}
