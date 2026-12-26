package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

type frozenCheckpointGroup struct {
	manifest    checkpoint.Manifest
	disks       []*diffstore.FrozenDisk
	directory   *os.File
	releaseOnce sync.Once
	releaseErr  error
}

// prepareCheckpointGroup performs capability/FD preparation before guest freeze.
// Metadata-only test/custom runtimes retain their existing synchronous boundary.
func prepareCheckpointGroup(ctx context.Context, req ctl.Request, opts RunOptions, disks []SnapDiskRef, save *checkpointMemorySave) (*checkpointMemorySave, error) {
	if req.CheckpointID == "" || req.ResumeAfter || req.DiskName != "" || opts.runtime == nil || opts.runtime.checkpointDirectoryOwner() == nil {
		return save, nil
	}
	for _, d := range disks {
		if d.Slot && d.SnapshotView == nil {
			continue
		}
		if d.FreezeCheckpoint == nil {
			return nil, ctl.ErrCheckpointUnsupported
		}
	}
	if save == nil {
		executable, err := artifact.HolderExecutable(opts.runtime.spec.HolderExecutable)
		if err != nil {
			return nil, err
		}
		if opts.checkpointStorage == nil {
			return nil, errors.New("checkpoint holder requires runtime storage")
		}
		if err = opts.checkpointStorage.ValidateHolderStorage(); err != nil {
			return nil, err
		}
		id, err := resource.NewClientID()
		if err != nil {
			return nil, err
		}
		preparation, err := memorycheckpoint.LockPreparation(opts.checkpointDir, req.CheckpointID)
		if err != nil {
			return nil, err
		}
		save = &checkpointMemorySave{holderID: id, checkpointID: req.CheckpointID, executable: executable, directory: opts.checkpointDir, preparation: preparation, cleanupDone: make(chan struct{}), ownershipDone: make(chan struct{}), logf: opts.memoryLogf}
		save.captureIdentity.Run.SandboxID = opts.SandboxID
		if opts.CurrentRun != nil {
			if req.HostRetirement == nil {
				save.abort()
				return nil, errors.New("managed checkpoint requires a host retirement permit")
			}
			p := req.HostRetirement
			if err = p.Validate(); err != nil || p.SandboxID != opts.CurrentRun.SandboxID || p.InstanceID != opts.CurrentRun.InstanceID || p.RunID != opts.CurrentRun.RunID || p.CheckpointID != req.CheckpointID {
				save.abort()
				return nil, holder.ErrConflict
			}
			save.captureIdentity.Run.InstanceID = opts.CurrentRun.InstanceID
			save.captureIdentity.Run.RunID = opts.CurrentRun.RunID
		}
		if req.HostRetirement != nil {
			save.captureIdentity.OperationID = req.HostRetirement.OperationID
		}
	}
	prepared := save
	success := false
	defer func() {
		if !success {
			prepared.abort()
		}
	}()
	directory, err := opts.runtime.checkpointDirectoryOwner().Duplicate()
	if err != nil {
		return nil, err
	}
	producer, err := resource.IdentifyProcess(os.Getpid())
	if err != nil {
		directory.Close()
		return nil, err
	}
	group := &frozenCheckpointGroup{directory: directory, manifest: checkpoint.Manifest{Version: 1, ID: save.holderID, CheckpointID: req.CheckpointID, DirectoryIdentity: opts.runtime.checkpointDirectoryOwner().Identity, Producer: producer, Capture: save.captureIdentity}}
	if opts.SourceBinding != nil && opts.SourceBinding.Checkpoint != nil {
		parent := checkpoint.Parent{SandboxRef: opts.SourceBinding.RuntimeRef}
		if opts.MemoryBinding != nil {
			parent.SnapshotRef = opts.MemoryBinding.RuntimeRef
		}
		if parent.SandboxRef != "" {
			group.manifest.Parents = []checkpoint.Parent{parent}
		}
	}
	if opts.runtime.hooks != nil && opts.runtime.hooks.Enabled() {
		group.manifest.RuntimeClientID = opts.runtime.hooks.ClientID()
	}
	save.group = group
	success = true
	return save, nil
}
func (s *checkpointMemorySave) frozenCheckpoint(opts RunOptions) *snapshot.FrozenCheckpointCapture {
	if s == nil || s.group == nil {
		return nil
	}
	g := s.group
	return &snapshot.FrozenCheckpointCapture{ID: g.manifest.ID, Abort: g.abort,
		Freeze: func(ctx context.Context, cp *sandboxfile.Checkpoint, disks []snapshot.DiskDiff) error {
			if len(g.disks) != 0 {
				return holder.ErrConflict
			}
			g.manifest.Generation = cp.Generation
			for i, d := range disks {
				if d.DiffID == "" {
					continue
				}
				frozen, err := d.FreezeCheckpoint(ctx)
				if err != nil {
					return fmt.Errorf("freeze checkpoint disk %d: %w", i, err)
				}
				g.disks = append(g.disks, frozen)
				data, err := checkpoint.Identify(frozen.Data)
				if err != nil {
					return err
				}
				var dirty checkpoint.FileIdentity
				if frozen.Pages.File != nil {
					dirty, err = checkpoint.Identify(frozen.Pages.File)
					if err != nil {
						return err
					}
				}
				name := "root"
				if i > 0 {
					name = opts.PortableConfig.Boot.Disks[i-1].Name
				}
				g.manifest.Disks = append(g.manifest.Disks, checkpoint.Disk{ID: checkpoint.DiskID(g.manifest.ID, d.DiffID), Name: name, Role: "overlay", Info: frozen.Info, Generation: frozen.Generation, Data: data, Dirty: dirty})
			}
			return nil
		},
		Commit: func(out *snapshot.Outputs) error {
			g.manifest.SandboxRef, g.manifest.SnapshotRef = out.SandboxRef, out.SnapshotRef
			if s.file != nil {
				source, controller := "", ""
				if s.managed() {
					source = s.hooks.ClientID()
					var err error
					controller, err = resource.CanonicalSocketPath(s.hooks.ControllerSocket())
					if err != nil {
						return err
					}
				}
				prepare := memorycheckpoint.VersionedRecord
				if s.sentryCapture != nil {
					prepare = memorycheckpoint.PreparedVersionedRecord
				}
				record, err := prepare(s.directory, g.manifest.ID, s.descriptor, s.file, out.SnapshotRef, out.SandboxRef, source, controller, s.external, s.captureIdentity)
				if err != nil {
					return err
				}
				g.manifest.Memory = &record
			}
			err := checkpoint.Commit(s.directory, g.manifest)
			if err != nil {
				found, _, readErr := checkpoint.Read(s.directory, g.manifest.ID)
				if errors.Is(readErr, os.ErrNotExist) {
					return err
				}
				if readErr == nil {
					a, _ := json.Marshal(found)
					b, _ := json.Marshal(g.manifest)
					if string(a) != string(b) {
						return holder.ErrConflict
					}
				}
				// A read failure cannot prove the decision absent. Retain the exact
				// sources and retry publication; never resume this execution.
			}
			s.committed.Store(true)
			for _, disk := range g.disks {
				disk.Commit()
			}
			opts.runtime.mu.Lock()
			opts.runtime.memorySave = s
			opts.runtime.mu.Unlock()
			preparationErr := s.releasePreparation()
			s.startUntilOwned(opts)
			close(s.ownershipDone)
			if preparationErr != nil {
				return errors.Join(snapshot.ErrCaptureCommitted, preparationErr)
			}
			return nil
		},
	}
}
func (g *frozenCheckpointGroup) abort() error {
	var err error
	for i := len(g.disks) - 1; i >= 0; i-- {
		err = errors.Join(err, g.disks[i].Abort())
	}
	if g.directory != nil {
		err = errors.Join(err, closeFrozenSource(g.directory))
	}
	return err
}
func (g *frozenCheckpointGroup) releaseProducer() error {
	g.releaseOnce.Do(func() {
		for _, disk := range g.disks {
			g.releaseErr = errors.Join(g.releaseErr, disk.ReleaseProducer())
		}
		g.releaseErr = errors.Join(g.releaseErr, closeFrozenSource(g.directory))
	})
	return g.releaseErr
}
func (s *checkpointMemorySave) captureIDs() []string {
	if s.group == nil {
		return []string{s.memoryID}
	}
	ids := []string{}
	for _, d := range s.group.manifest.Disks {
		ids = append(ids, d.ID)
	}
	if s.memoryID != "" {
		ids = append(ids, s.memoryID)
	}
	return ids
}
func (s *checkpointMemorySave) holderInputs(args []string) ([]string, []*os.File, error) {
	if s.group == nil {
		return args, []*os.File{s.file}, nil
	}
	if err := checkpoint.Commit(s.directory, s.group.manifest); err != nil {
		return nil, nil, err
	}
	// Geometry seals cannot be undone. Keep the MemoryFile growable for
	// abort until the group decision is durable, including on retry.
	if s.sentryCapture != nil {
		if err := s.sentryCapture.SealGeometry(); err != nil {
			return nil, nil, err
		}
	}
	if err := s.group.manifest.EnsureMembers(s.directory); err != nil {
		return nil, nil, err
	}
	// Construct a fresh positional inventory for each exec; never infer FDs
	// from another process or from a stale launch attempt.
	files := []*os.File{}
	if s.file != nil {
		files = append(files, s.file)
		args = append(args, "--mem-from", "3", "--mem-ref", s.memoryID)
	}
	args = append(args, "--checkpoint-ref", s.group.manifest.ID, "--directory-from", fmt.Sprint(3+len(files)))
	files = append(files, s.group.directory)
	for i, d := range s.group.disks {
		n := 3 + len(files)
		dirty := "-"
		files = append(files, d.Data, d.Lock)
		if d.Pages.File != nil {
			dirty = fmt.Sprint(3 + len(files))
			files = append(files, d.Pages.File)
		}
		args = append(args, "--disk-from", fmt.Sprintf("%s:%d:%d:%s", s.group.manifest.Disks[i].Info.DiffID, n, n+1, dirty))
	}
	return args, files, nil
}
func (r *Runtime) releaseCheckpointProducer() error {
	r.mu.Lock()
	save := r.memorySave
	r.mu.Unlock()
	if save == nil || save.group == nil {
		return nil
	}
	<-save.ownershipDone
	return save.group.releaseProducer()
}

func (s *checkpointMemorySave) finishExitedGroup(storage *artifact.ProcessStorage) error {
	owner, err := resource.NewClientID()
	if err != nil {
		return err
	}
	inputs := artifact.CheckpointInputs{Directory: s.group.directory, Disks: map[string]artifact.CheckpointDiskFiles{}}
	for i, d := range s.group.disks {
		inputs.Disks[s.group.manifest.Disks[i].Info.DiffID] = artifact.CheckpointDiskFiles{Data: d.Data, Lock: d.Lock, Dirty: d.Pages.File}
	}
	if s.file != nil {
		inputs.Memory, err = memorycheckpoint.ReadOnlyMemfd(int(s.file.Fd()))
		if err != nil {
			return err
		}
		defer inputs.Memory.Close()
	}
	tasks, cleanup, err := storage.HolderCheckpointTasks(context.Background(), s.directory, s.group.manifest.ID, owner, ctl.SnapshotModeLocal, inputs)
	if err != nil {
		return err
	}
	defer cleanup()
	store, err := holder.NewStore(s.directory)
	if err != nil {
		return err
	}
	runtime, err := holder.NewRuntime(store, owner, tasks, false)
	if err != nil {
		return err
	}
	defer runtime.AbortStartup()
	if err = runtime.PrepareSources(context.Background()); err != nil {
		return err
	}
	if err = runtime.PrepareListener(); err != nil {
		return err
	}
	if err = runtime.PublishProvider(); err != nil {
		return err
	}
	if err = runtime.Run(); err != nil {
		return err
	}
	return closeFrozenSource(s.file)
}
