package sandbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

// CheckpointFollower owns one successor claim and the whole pending disk set.
// No member opens the active DIFF until all members are local and the directory
// owner has been acquired and checked. Private cache writes survive that switch.
type CheckpointFollower struct {
	directory string
	group     checkpoint.Manifest
	claim     checkpoint.Successor
	storage   *artifact.ProcessStorage
	pin       io.Closer
	mu        sync.Mutex
	disks     map[string]*diffstore.Disk
	before    []func(*diffstore.DirectoryOwner) error
	owner     *diffstore.DirectoryOwner
	err       error
	ctx       context.Context
	cancel    context.CancelFunc
	started   bool
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
}

func PrepareCheckpointFollower(ctx context.Context, storage *artifact.ProcessStorage, pins *artifact.PinnedDiffCheckpoints, directory, sid string, run *artifact.CurrentRun, cfg *config.PortableSandboxConfig) (*CheckpointFollower, []string, error) {
	if pins == nil || pins.Group == nil {
		return nil, nil, nil
	}
	physical, err := filepath.EvalSymlinks(directory)
	if errors.Is(err, os.ErrNotExist) {
		// A fresh destination has no active writer to inherit. Ordinary
		// cross-directory materialization creates it after source validation.
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if physical != pins.Directory || pins.Group.Capture.Run.SandboxID != sid {
		return nil, nil, nil
	}
	if cfg == nil || !cfg.IsCheckpoint() {
		return nil, nil, holder.ErrConflict
	}
	g := *pins.Group
	state, err := g.State(directory)
	if err != nil {
		return nil, nil, err
	}
	if state.DisksLocal {
		owner, err := diffstore.LockExistingDirectory(directory)
		if err == nil {
			if owner.Identity != g.DirectoryIdentity {
				owner.Close()
				return nil, nil, holder.ErrConflict
			}
			ids, checkErr := pins.ReopenIDs(directory, cfg)
			checkErr = errors.Join(checkErr, owner.Close())
			if checkErr != nil {
				return nil, nil, checkErr
			}
			if len(ids) == 0 {
				return nil, nil, nil // An older head must be materialized.
			}
			// Even fully local members need an exclusive successor claim.
		}
		if err != nil && !errors.Is(err, diffstore.ErrBusy) {
			return nil, nil, err
		}
	}
	ids, err := pins.FrozenIDs(directory, cfg)
	if err != nil {
		return nil, nil, err
	}
	runID := ""
	if run != nil {
		if err = run.Validate(); err != nil {
			return nil, nil, err
		}
		if run.SandboxID != sid || run.InstanceID != g.Capture.Run.InstanceID || run.RunID == g.Capture.Run.RunID {
			return nil, nil, holder.ErrConflict
		}
		runID = run.RunID
	} else {
		runID, err = resource.NewClientID()
		if err != nil {
			return nil, nil, err
		}
	}
	store, err := holder.NewStore(directory)
	if err != nil {
		return nil, nil, err
	}
	pin, _, err := store.Protect(g.ID)
	if err != nil {
		return nil, nil, err
	}
	claim, err := checkpoint.ClaimSuccessor(directory, g.ID, runID)
	if err != nil {
		pin.Close()
		return nil, nil, err
	}
	life, cancel := context.WithCancel(VMLifecycleContext(ctx))
	f := &CheckpointFollower{directory: physical, group: g, claim: claim, storage: storage, pin: pin, ctx: life, cancel: cancel, done: make(chan struct{}), disks: map[string]*diffstore.Disk{}}
	return f, ids, nil
}
func (f *CheckpointFollower) View(ctx context.Context, id string) (*diffstore.View, error) {
	return f.storage.OpenCheckpointMember(ctx, f.directory, f.group.ID, id)
}
func (f *CheckpointFollower) Open(ctx context.Context, b CheckpointDiskBinding, base diffstore.BlockReader, opts ...diffstore.DiskOption) (*diffstore.Disk, error) {
	d, err := f.group.DiskByID(b.DiffID)
	if err != nil {
		return nil, err
	}
	// Resolve only the parent: a pending Holder owns the active DIFF, so
	// validating the binding must not open or require that file. Carry the
	// canonical path into takeover as well as this identity comparison.
	parent, err := filepath.EvalSymlinks(filepath.Dir(b.Path))
	if err != nil {
		return nil, err
	}
	b.Path = filepath.Join(parent, filepath.Base(b.Path))
	if d.Info.BaseID != b.BaseID || b.Path != filepath.Join(f.directory, "diffs", b.DiffID+".diff") {
		return nil, holder.ErrConflict
	}
	view, err := f.View(ctx, b.DiffID)
	if err != nil {
		return nil, err
	}
	cow, err := diffstore.OpenFollowingDisk(diffstore.FollowingDisk{Path: b.Path, CheckpointID: f.group.CheckpointID, DiffID: b.DiffID, BaseID: b.BaseID, Size: d.Info.LogicalSize, Upper: view}, base, opts...)
	if err != nil {
		view.Close()
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.started || f.disks[b.DiffID] != nil {
		cow.Close()
		return nil, holder.ErrConflict
	}
	f.disks[b.DiffID] = cow
	return cow, nil
}
func (f *CheckpointFollower) BeforeTakeover(fn func(*diffstore.DirectoryOwner) error) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.started {
		return holder.ErrConflict
	}
	f.before = append(f.before, fn)
	return nil
}
func (f *CheckpointFollower) Start() {
	f.mu.Lock()
	if f.started {
		f.mu.Unlock()
		return
	}
	f.started = true
	f.mu.Unlock()
	go func() {
		err := f.takeover()
		if err != nil {
			err = errors.Join(err, checkpoint.SetSuccessorPhase(f.directory, f.group.ID, f.claim, "failed"))
		}
		f.mu.Lock()
		f.err = err
		if err != nil {
			for _, d := range f.disks {
				d.FailOwnership(err)
			}
		}
		f.mu.Unlock()
		close(f.done)
	}()
}
func (f *CheckpointFollower) takeover() error {
	if len(f.disks) != len(f.group.Disks) {
		return errors.New("checkpoint takeover: incomplete disk set")
	}
	timer := time.NewTicker(10 * time.Millisecond)
	defer timer.Stop()
	var nextStatus time.Time
	statusTimeouts := make(map[string]int)
	records, err := holder.NewStore(f.directory)
	if err != nil {
		return err
	}
	for {
		if err := f.ctx.Err(); err != nil {
			return err
		}
		state, err := f.group.State(f.directory)
		if err != nil {
			return err
		}
		if state.SaveError != nil {
			return state.SaveError
		}
		if !state.Readable {
			return fmt.Errorf("%w: checkpoint predecessor", holder.ErrUnavailable)
		}
		if !state.DisksLocal && time.Now().After(nextStatus) {
			for _, disk := range f.group.Disks {
				statusCtx, cancel := context.WithTimeout(f.ctx, time.Second)
				err := holder.CheckSaveError(statusCtx, records, disk.ID)
				probeErr := statusCtx.Err()
				cancel()
				if err != nil {
					// Cancellation closes the probe socket. One slow status reply is
					// not a save failure; recheck the same readable provider with a
					// finite budget. Confirmed errors and identity changes fail now.
					if f.ctx.Err() == nil && errors.Is(probeErr, context.DeadlineExceeded) && errors.Is(err, context.DeadlineExceeded) {
						statusTimeouts[disk.ID]++
						if statusTimeouts[disk.ID] < 3 {
							continue
						}
						return fmt.Errorf("%w: checkpoint member %s save status unavailable after 3 probes: %w", holder.ErrUnavailable, disk.ID, err)
					}
					return err
				}
				delete(statusTimeouts, disk.ID)
			}
			nextStatus = time.Now().Add(100 * time.Millisecond)
		}
		if state.DisksLocal {
			owner, err := diffstore.LockExistingDirectory(f.directory)
			if err == nil {
				if owner.Identity != f.group.DirectoryIdentity {
					owner.Close()
					return holder.ErrConflict
				}
				if err = checkpoint.CheckSuccessor(f.directory, f.group.ID, f.claim); err != nil {
					owner.Close()
					return err
				}
				store, _ := holder.NewStore(f.directory)
				generations := map[string]uint64{}
				disks := []*diffstore.Disk{}
				for _, d := range f.group.Disks {
					r, e := store.Read(d.ID)
					if e != nil {
						owner.Close()
						return e
					}
					v, e := f.group.ReadVersion(d, r)
					if e != nil {
						owner.Close()
						return e
					}
					generations[d.Info.DiffID] = v.Generation
					disks = append(disks, f.disks[d.Info.DiffID])
				}
				err = diffstore.TakeoverDisks(f.ctx, owner, disks, generations, func() error {
					for _, fn := range f.before {
						if err := fn(owner); err != nil {
							return err
						}
					}
					return checkpoint.SetSuccessorPhase(f.directory, f.group.ID, f.claim, "owned")
				})
				if err != nil {
					owner.Close()
					return err
				}
				f.mu.Lock()
				f.owner = owner
				f.mu.Unlock()
				return nil
			}
			if !errors.Is(err, diffstore.ErrBusy) {
				return err
			}
		}
		select {
		case <-f.ctx.Done():
			return f.ctx.Err()
		case <-timer.C:
		}
	}
}
func (f *CheckpointFollower) Wait(ctx context.Context) error {
	if f == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.done:
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}
func (f *CheckpointFollower) Owner() *diffstore.DirectoryOwner {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.owner
}
func (f *CheckpointFollower) Stop() {
	if f == nil {
		return
	}
	f.cancel()
	f.Start()
	<-f.done
}
func (f *CheckpointFollower) Close() error {
	if f == nil {
		return nil
	}
	f.closeOnce.Do(func() {
		f.Stop()
		f.closeErr = errors.Join(checkpoint.ReleaseSuccessor(f.directory, f.group.ID, f.claim), f.Owner().Close(), f.pin.Close())
	})
	return f.closeErr
}
func (p *CheckpointDiskPlan) Following() *CheckpointFollower {
	if p == nil {
		return nil
	}
	return p.Follower
}
func (p *CheckpointDiskPlan) OpenDisk(ctx context.Context, path string, base diffstore.BlockReader, init diffstore.DiffInit, opts ...diffstore.DiskOption) (*diffstore.Disk, error) {
	if p != nil && p.Follower != nil {
		for _, b := range p.Disks {
			if b.Path == path {
				return p.Follower.Open(ctx, b, base, opts...)
			}
		}
		return nil, holder.ErrConflict
	}
	return diffstore.OpenDisk(path, base, init, opts...)
}

func (p *CheckpointDiskPlan) SetFollower(f *CheckpointFollower) {
	p.Follower = f
	for i := range p.Disks {
		p.Disks[i].Follower = f
	}
}
func (b CheckpointDiskBinding) ValidateFilesystem(ctx context.Context, base diffstore.BlockReader) error {
	v, err := b.Follower.View(ctx, b.DiffID)
	if err != nil {
		return err
	}
	return errors.Join(diffstore.ValidateDiffTemplateExt4(ctx, v, base), v.Close())
}

func openColdPlannedSource(ctx context.Context, disk config.DiskConfig, writer string, storage *artifact.ProcessStorage, locations config.RefLocations, plan *CheckpointDiskPlan, index int, opts ...diffstore.DiskOption) (diffstore.BlockReader, int64, string, error) {
	if plan.Following() == nil {
		return openColdDiskSource(ctx, disk, writer, storage, locations, opts...)
	}
	member, err := plan.Follower.group.DiskByID(plan.Disks[index].DiffID)
	if err != nil {
		return nil, 0, "", err
	}
	source := disk.SourceDefinition()
	if source.Size != nil && *source.Size != member.Info.LogicalSize {
		return nil, 0, "", errors.New("checkpoint disk capacity mismatch")
	}
	source.Size = nil
	source.DiffTemplate = ""
	if source.Base == "" {
		return nil, member.Info.LogicalSize, "", nil
	}
	base, size, _, err := OpenDiskV1Source(ctx, source, storage, locations, opts...)
	if err == nil && size > member.Info.LogicalSize {
		err = errors.New("checkpoint disk smaller than immutable base")
	}
	if err != nil && base != nil {
		err = errors.Join(err, base.Close())
		base = nil
	}
	return base, member.Info.LogicalSize, "", err
}
func (r *Runtime) checkpointDirectoryOwner() *diffstore.DirectoryOwner {
	if f := r.spec.checkpointPlan.Following(); f != nil {
		return f.Owner()
	}
	return r.checkpointOwner
}

// Capture and maintenance admission wait outside the guest/capture/source locks.
// The ready channel also publishes the initialized maintenance pointer.
func (h *SnapshotHandler) waitCheckpointOwnership(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if h.checkpointOwnershipReady != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-h.checkpointOwnershipReady:
		}
		if h.checkpointOwnershipErr != nil {
			return h.checkpointOwnershipErr
		}
	}
	h.diskRefsMu.RLock()
	disks := append([]SnapDiskRef(nil), h.Disks...)
	h.diskRefsMu.RUnlock()
	for _, d := range disks {
		if d.WaitOwnership != nil {
			if err := d.WaitOwnership(ctx); err != nil {
				return err
			}
		}
		if d.WaitMaterialized != nil {
			if err := d.WaitMaterialized(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}
func (h *SnapshotHandler) initializeFollowingMaintenance(ctx context.Context, f *CheckpointFollower, publish func() error) {
	h.checkpointOwnershipReady = make(chan struct{})
	if h.runtime != nil {
		h.runtime.checkpointMaintenanceClose = h.closeCheckpointMaintenance
	}
	go func() {
		err := f.Wait(ctx)
		if err == nil {
			err = h.startCheckpointMaintenance(ctx, f.Owner())
		}
		if err == nil && publish != nil {
			err = publish()
		}
		h.checkpointOwnershipErr = err
		close(h.checkpointOwnershipReady)
	}()
}
func (h *SnapshotHandler) closeCheckpointMaintenance() error {
	if h.checkpointOwnershipReady != nil {
		<-h.checkpointOwnershipReady
	}
	return h.checkpointMaintenance.Close()
}
