package sandbox

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/internal/diskpolicy"
	"github.com/kuasar-sandbox/sandboxer/internal/executor"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
)

// DeriveRuntimeOptions supplies the artifact access, source provenance, and
// host paths needed to derive the same disk shape that Launch will use.
// Launch contributes access and provenance only; cfg remains authoritative for
// the effective runtime configuration and root/data-disk layout.
type DeriveRuntimeOptions struct {
	// Executor selects the disk inspection policy and binds the result.
	// Empty requires KVM. For portable inputs use the concrete value
	// returned by OpenRunSourceForExecutor.
	Executor         string
	HolderExecutable string
	Launch           LaunchSpec
	// EnableCheckpoint selects the same versioned writer policy as RuntimeSpec.
	// Candidate source writers are inspected without taking directory ownership;
	// Launch rechecks them after acquiring the owner. No writer is opened here.
	EnableCheckpoint bool
	// Deprecated: only selects automatic Live reception (including BindDisk). New checkpoints use local.
	CheckpointMode string
	// SandboxID enables inspection of the default root/data DIFF paths. BaseRoot
	// and PathID then default exactly as in StartRuntime. Without SandboxID no
	// default DIFF is inspected: a future generated identity is not yet known.
	// A supplied PathID is sufficient to identify the checkpoint directory,
	// whose writer filenames do not use SandboxID. Explicit checkpoint DIFFs
	// require a known directory. These values are retained in RuntimeSpec.
	BaseRoot, SandboxID, PathID string
	frozenCheckpoint            bool // capacity comes from the frozen group, never the active writer
}

// DeriveRuntimeSpec derives a host-bound cold configuration using storage and
// locations. Use DeriveRuntimeSpecWithOptions for a portable source, a scoped
// Bundle fetcher, checkpoint versions, or an existing default DIFF.
func DeriveRuntimeSpec(ctx context.Context, cfg *config.SandboxConfig, storage *artifact.ProcessStorage, locations config.RefLocations) (RuntimeSpec, error) {
	if storage == nil {
		return RuntimeSpec{}, errors.New("derive runtime spec: config and storage required")
	}
	return DeriveRuntimeSpecWithOptions(ctx, cfg, DeriveRuntimeOptions{Launch: LaunchSpec{Storage: storage, RefLocations: locations}})
}

// DeriveRuntimeSpecWithOptions reads the disk capacities needed by StartRuntime.
// It clones cfg before binding self and relative source refs, leaving cfg's
// graph unbound for the eventual Launch.
// With an ordinary RunSource.Apply result, it also binds the source/C0 identity
// and selected host boot paths for StartRuntime's portable identity checks.
// Keep that LaunchSpec intact for Start/Launch. Host kernel/runtime files are
// not opened here; StartRuntime checks their current metadata before VM startup.
//
// Storage, Fetcher, and Bundle selectors are borrowed, as in Launch. When Storage
// is absent, Credentials creates storage owned only by this call; without either
// one, local-only storage is used and an explicit Fetcher is still honored. The
// caller keeps source-scoped Fetchers and their Bundle readers open for this call
// and for any later Launch that reuses them. All temporary readers and checkpoint
// version pins are released before return. Derivation does not start a VM, open
// a writable DIFF, materialize a checkpoint, or create target run/base directories.
func DeriveRuntimeSpecWithOptions(ctx context.Context, cfg *config.SandboxConfig, opts DeriveRuntimeOptions) (_ RuntimeSpec, retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RuntimeSpec{}, err
	}
	selected, err := executor.Cold(opts.Executor)
	if err != nil {
		return RuntimeSpec{}, err
	}
	if selected == executor.GVisor {
		ctx = diskpolicy.WithOpaque(ctx)
	}
	clone, err := cloneSDKConfig(cfg)
	if err != nil {
		return RuntimeSpec{}, err
	}
	preparedHost, err := deriveSourceHostIdentity(clone, opts.Launch)
	if err != nil {
		return RuntimeSpec{}, err
	}
	opts, err = normalizeDeriveRuntimeOptions(opts)
	if err != nil {
		return RuntimeSpec{}, err
	}
	if opts.Launch.Storage != nil && opts.Launch.Credentials != nil {
		return RuntimeSpec{}, errors.New("derive runtime spec: Storage and Credentials are mutually exclusive")
	}
	if opts.Launch.Storage == nil {
		credentials := ArtifactCredentials{Config: opts.Launch.ManifestConfig}
		if opts.Launch.Credentials != nil {
			credentials = *opts.Launch.Credentials
		}
		opts.Launch.ManifestConfig = credentials.Config
		opts.Launch.Storage, err = artifact.NewProcessStorageWithCustomerKey(credentials.Config, credentials.CustomerKey)
		if err != nil {
			return RuntimeSpec{}, err
		}
		defer func() { retErr = errors.Join(retErr, opts.Launch.Storage.Close()) }()
	}
	if source := opts.Launch.SourceBinding; source != nil {
		if source.Checkpoint != nil {
			if err := source.Checkpoint.Validate(opts.Launch.PortableConfig); err != nil {
				return RuntimeSpec{}, fmt.Errorf("derive checkpoint shape: %w", err)
			}
		}
		if err := bindRuntimeDiskGraph(clone, opts.Launch.PortableConfig, source); err != nil {
			return RuntimeSpec{}, fmt.Errorf("Sandbox source binding: %w", err)
		}
	}
	if err := ValidateCheckpointCapacity(clone, opts.EnableCheckpoint); err != nil {
		return RuntimeSpec{}, err
	}
	var checkpointSizes []int64
	var pins *artifact.PinnedDiffCheckpoints
	if source := opts.Launch.SourceBinding; source != nil && source.Checkpoint != nil {
		pins, err = opts.Launch.Storage.PinDiffCheckpoints(ctx, source.RelativeDir, source.Checkpoint)
		if err != nil {
			return RuntimeSpec{}, fmt.Errorf("derive checkpoint shape: %w", err)
		}
		defer func() { retErr = errors.Join(retErr, pins.Close()) }()
		checkpointSizes, err = runtimeCheckpointSizes(clone, opts.Launch.PortableConfig, pins)
		if err != nil {
			return RuntimeSpec{}, err
		}
	}
	if opts.EnableCheckpoint {
		if err := deriveCheckpointTargets(clone, &opts, pins); err != nil {
			return RuntimeSpec{}, fmt.Errorf("derive checkpoint shape: %w", err)
		}
	}
	shape, err := deriveBoundRuntimeSpec(ctx, clone, opts, checkpointSizes)
	if err != nil {
		return RuntimeSpec{}, err
	}
	shape.Executor = selected
	shape.preparedHost = preparedHost
	return shape, nil
}

func normalizeDeriveRuntimeOptions(opts DeriveRuntimeOptions) (DeriveRuntimeOptions, error) {
	if _, err := NormalizeCheckpointMode(opts.EnableCheckpoint, opts.CheckpointMode); err != nil {
		return opts, err
	}
	if opts.SandboxID != "" {
		if err := validateSandboxID(opts.SandboxID); err != nil {
			return opts, err
		}
		pathID, err := ResolvePathID(opts.SandboxID, opts.PathID)
		if err != nil {
			return opts, err
		}
		opts.PathID = pathID
	} else if opts.PathID != "" {
		if err := ValidatePathID(opts.PathID); err != nil {
			return opts, err
		}
	}
	if opts.BaseRoot == "" && (opts.SandboxID != "" || opts.EnableCheckpoint && opts.PathID != "") {
		opts.BaseRoot = DefaultBaseRoot
	}
	return opts, nil
}

// deriveCheckpointTargets mirrors PrepareCheckpointDiskPlan's selection on an
// owned config clone. New writers have no existing file and use template/base
// capacity. A current same-directory source can instead reuse its exact DIFF,
// whose capacity takes precedence over a template. This is a read-only hint:
// prepareColdCheckpoint repeats ReopenIDs while holding directory ownership.
func deriveCheckpointTargets(cfg *config.SandboxConfig, opts *DeriveRuntimeOptions, pins *artifact.PinnedDiffCheckpoints) error {
	var directory string
	var reopen []string
	if opts.PathID != "" {
		var err error
		directory, err = filepath.Abs(filepath.Join(DefaultBaseDir(opts.BaseRoot, opts.PathID), "checkpoint"))
		if err != nil {
			return err
		}
		if pins != nil {
			if info, err := os.Stat(directory); err == nil {
				if !info.IsDir() {
					return errors.New("checkpoint target is not a directory")
				}
				if pins.Group != nil {
					reopen, err = pins.FrozenIDs(directory, opts.Launch.PortableConfig)
					if err == nil && len(reopen) != 0 {
						// While H owns the directory, even a capacity probe would
						// be an unauthorized read of its active DIFF.
						owner, lockErr := diffstore.LockExistingDirectory(directory)
						if lockErr == nil {
							reopen, err = pins.ReopenIDs(directory, opts.Launch.PortableConfig)
							err = errors.Join(err, owner.Close())
						} else if !errors.Is(lockErr, diffstore.ErrBusy) {
							err = lockErr
						}
						opts.frozenCheckpoint = len(reopen) != 0
					}
				} else {
					reopen, err = pins.ReopenIDs(directory, opts.Launch.PortableConfig)
				}
				if err != nil {
					return err
				}
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	roots := []*config.RootConfig{&cfg.Boot.Root}
	for i := range cfg.Boot.Disks {
		roots = append(roots, &cfg.Boot.Disks[i].RootConfig)
	}
	for i, root := range roots {
		if i > 0 && cfg.Boot.Disks[i-1].Unbound() {
			continue
		}
		target := &root.Diff
		if root.Overlay != nil {
			target = &root.Overlay.Diff
		}
		if *target != "" && directory == "" {
			return errors.New("explicit checkpoint DIFF requires SandboxID or PathID")
		}
		if err := validateCheckpointDiffTarget(*target, directory, len(reopen) != 0); err != nil {
			return err
		}
		*target = ""
		if len(reopen) != 0 {
			*target = "file://" + filepath.Join(directory, "diffs", reopen[i]+".diff")
		}
	}
	return nil
}

// The opaque bridge takes exactly one lower and one writable generation.
// Reject unsupported shapes before any disk source is opened.
func checkOpaqueShape(ctx context.Context, cfg *config.SandboxConfig) error {
	if !diskpolicy.Opaque(ctx) {
		return nil
	}
	if cfg.Boot.Root.Overlay == nil || cfg.Boot.Root.Base == "" || len(cfg.Boot.Disks) != 0 {
		return errors.New("gvisor: one overlay root with an external image and no additional disks is required")
	}
	return nil
}

// deriveBoundRuntimeSpec consumes an already-bound configuration. Run has
// already bound/materialized its source and selected checkpoint writers, so it
// calls this core directly with explicit paths and no additional source pins.
// Callers supply a config clone when the returned spec must not alias cfg.
func deriveBoundRuntimeSpec(ctx context.Context, cfg *config.SandboxConfig, opts DeriveRuntimeOptions, checkpointSizes []int64) (RuntimeSpec, error) {
	if err := checkOpaqueShape(ctx, cfg); err != nil {
		return RuntimeSpec{}, err
	}
	var err error
	opts, err = normalizeDeriveRuntimeOptions(opts)
	if err != nil {
		return RuntimeSpec{}, err
	}
	launch := opts.Launch
	diskStorage, err := borrowLaunchDiskStorage(launch)
	if err != nil {
		return RuntimeSpec{}, err
	}
	defer diskStorage.Close()
	opener := FileStreamOpener(func(ctx context.Context, path string, ref manifest.Ref) (fetch.Stream, error) {
		return openLaunchFile(ctx, launch, path, ref, launch.RefLocations)
	})
	var diffOpts []diffstore.DiskOption
	if launchCodec(launch) != nil {
		keyFn := launchKey(launch)
		if keyFn == nil {
			return RuntimeSpec{}, errors.New("diff encryption requires customer key")
		}
		key, err := keyFn()
		if err != nil {
			return RuntimeSpec{}, err
		}
		diffOpts = append(diffOpts, diffstore.WithDiffEncryption(key, launchRequired(launch)))
		clear(key[:])
	}
	defaultBaseDir := DefaultBaseDir(opts.BaseRoot, opts.PathID)
	derive := func(root *config.RootConfig, name string, index int) (RuntimeDiskSpec, error) {
		d := RuntimeDiskSpec{Name: name, Overlay: root.Overlay != nil}
		if err := ctx.Err(); err != nil {
			return d, err
		}
		base, lowers := root.Base, root.BaseFromRefs
		diffURI, template := root.Diff, root.DiffTemplate
		if root.Overlay != nil {
			reader, _, err := OpenRootImageBlockReaderWithOpener(ctx, root.Base, launchFetcher(launch), launch.RefLocations, launchCodec(launch), launchRequired(launch), opener)
			if err != nil {
				return d, err
			}
			d.BaseCapacity = reader.Size()
			if err := reader.Close(); err != nil {
				return d, err
			}
			base, lowers = root.Overlay.Base, root.Overlay.BaseFromRefs
			diffURI, template = root.Overlay.Diff, root.Overlay.DiffTemplate
		}
		var baseSize int64
		if base != "" {
			reader, _, err := OpenLayeredBlockReaderWithOpener(ctx, append([]string{base}, lowers...), launchFetcher(launch), launch.RefLocations, launchCodec(launch), launchRequired(launch), opener)
			if err != nil {
				return d, err
			}
			baseSize = reader.Size()
			if err := reader.Close(); err != nil {
				return d, err
			}
		}
		if checkpointSizes != nil {
			if baseSize > checkpointSizes[index] {
				return d, fmt.Errorf("checkpoint disk %q logical size %d is smaller than immutable base size %d", name, checkpointSizes[index], baseSize)
			}
			baseSize = checkpointSizes[index]
		}
		if diffURI == "" && !opts.EnableCheckpoint && opts.SandboxID != "" {
			if index == 0 {
				diffURI = DefaultDiffURIForBaseDir(defaultBaseDir, opts.SandboxID)
			} else {
				diffURI = DefaultDiskDiffURI(defaultBaseDir, opts.SandboxID, fmt.Sprintf("disk%d", index-1))
			}
		}
		if opts.frozenCheckpoint {
			d.WritableCapacity = checkpointSizes[index]
			return d, nil
		}
		capacity, err := runtimeWritableCapacity(ctx, diffURI, template, baseSize, diskStorage, launch.RefLocations, diffOpts)
		d.WritableCapacity = capacity
		return d, err
	}
	root, err := derive(&cfg.Boot.Root, "root", 0)
	if err != nil {
		return RuntimeSpec{}, fmt.Errorf("derive root shape: %w", err)
	}
	shapes := []RuntimeDiskSpec{root}
	for i, disk := range cfg.Boot.Disks {
		if disk.Slot != nil || disk.PureBlock || disk.Disk != nil {
			var size int64
			var err error
			switch {
			case disk.Unbound():
				size, err = disk.Slot.Capacity()
			case checkpointSizes != nil:
				size = checkpointSizes[i+1]
			default:
				writer := disk.Diff
				if writer == "" && opts.SandboxID != "" && !opts.EnableCheckpoint {
					writer = DefaultDiskDiffURI(defaultBaseDir, opts.SandboxID, fmt.Sprintf("disk%d", i))
				}
				var reader diffstore.BlockReader
				reader, size, _, err = openColdDiskSource(ctx, disk, writer, diskStorage, launch.RefLocations, diffOpts...)
				if reader != nil {
					err = errors.Join(err, reader.Close())
				}
				if err == nil {
					// The opener already computed fresh template/base capacity. Read
					// writer metadata only when this target actually exists.
					var actual int64
					actual, err = runtimeWritableCapacity(ctx, writer, "", size, diskStorage, launch.RefLocations, diffOpts)
					if err == nil && actual < size {
						err = fmt.Errorf("existing writer capacity %d smaller than disk source %d", actual, size)
					}
					size = actual
				}
			}
			if err != nil {
				return RuntimeSpec{}, fmt.Errorf("derive disk %q shape: %w", disk.Name, err)
			}
			shapes = append(shapes, RuntimeDiskSpec{Name: disk.Name, Slot: disk.Slot != nil, capacityChange: disk.Slot != nil && disk.Slot.Size == nil && size != 0, WritableCapacity: size})
			continue
		}
		shape, err := derive(&disk.RootConfig, disk.Name, i+1)
		if err != nil {
			return RuntimeSpec{}, fmt.Errorf("derive disk %q shape: %w", disk.Name, err)
		}
		shapes = append(shapes, shape)
	}
	if err := ctx.Err(); err != nil {
		return RuntimeSpec{}, err
	}
	spec := runtimeSpecFromConfig(cfg, shapes)
	spec.EnableCheckpoint = opts.EnableCheckpoint
	spec.HolderExecutable = opts.HolderExecutable
	spec.CheckpointMode = opts.CheckpointMode
	spec.BaseRoot, spec.SandboxID, spec.PathID = opts.BaseRoot, opts.SandboxID, opts.PathID
	return spec, nil
}

func runtimeWritableCapacity(ctx context.Context, diffURI, template string, baseSize int64, storage *artifact.ProcessStorage, locations config.RefLocations, opts []diffstore.DiskOption) (int64, error) {
	if diffURI != "" {
		scheme, path, ok := config.SchemeAndPath(diffURI)
		if !ok || scheme != "file" {
			return 0, fmt.Errorf("invalid diff URI %q", diffURI)
		}
		exists, err := existingDiff(path)
		if err != nil {
			return 0, err
		}
		if exists {
			return diffstore.ExistingDiffCapacity(path, opts...)
		}
	}
	if template != "" {
		ref, err := config.ParseDiffTemplate(template)
		if err != nil {
			return 0, err
		}
		if ref.Kind == config.DiffTemplateMkfs && baseSize != 0 {
			return 0, errors.New("mkfs template requires a writable device without a COW base")
		}
		size, err := TemplateCapacity(ctx, ref.String(), storage, locations)
		if err == nil && size < baseSize {
			return 0, fmt.Errorf("template capacity %d smaller than base %d", size, baseSize)
		}
		return size, err
	}
	if baseSize > 0 {
		if err := diffstore.ValidateWritableSize(baseSize); err != nil {
			return 0, err
		}
		return baseSize, nil
	}
	return 0, errors.New("no source for writable disk capacity")
}

func runtimeCheckpointSizes(cfg *config.SandboxConfig, portable *config.PortableSandboxConfig, pins *artifact.PinnedDiffCheckpoints) ([]int64, error) {
	if len(cfg.Boot.Disks) != len(portable.Boot.Disks) {
		return nil, errors.New("derive checkpoint shape: disk topology mismatch")
	}
	if pins.Root.Info().BaseID != artifact.DiffCheckpointBaseID(portable.Boot.Root) {
		return nil, errors.New("derive checkpoint shape: root base binding mismatch")
	}
	sizes := []int64{int64(pins.Root.Size())}
	for i, disk := range cfg.Boot.Disks {
		base := portable.Boot.Disks[i]
		if disk.Name != base.Name {
			return nil, errors.New("derive checkpoint shape: disk topology mismatch")
		}
		if base.Unbound() {
			n, err := base.Slot.Capacity()
			if err != nil {
				return nil, err
			}
			sizes = append(sizes, n)
			continue
		}
		view := pins.Disks[disk.Name]
		if view == nil || view.Info().BaseID != artifact.DiffCheckpointBaseID(base.PortableRootConfig) {
			return nil, fmt.Errorf("derive checkpoint shape: disk %q base binding mismatch", disk.Name)
		}
		sizes = append(sizes, int64(view.Size()))
	}
	return sizes, nil
}
