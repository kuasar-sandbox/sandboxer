package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

// Capture retains the resource session until either an independent Holder owns
// the source or a failed, already charged handoff has been localized in place.
type checkpointResourceHooks interface {
	Enabled() bool
	AbortBudgetFreeze()
	ClientID() string
	ControllerSocket() string
	SplitMemory(context.Context, string, uint64) error
	SupportsDeferredVMMExit() bool
}

type checkpointMemorySave struct {
	group                                        *frozenCheckpointGroup
	hooks                                        checkpointResourceHooks
	parents, external                            []string
	file                                         *os.File
	memoryID, holderID, checkpointID, executable string
	revision                                     uint64
	descriptor                                   memorycheckpoint.Descriptor
	process                                      *holder.Process
	committed                                    atomic.Bool
	deferredVMM                                  bool
	chExited                                     <-chan struct{}
	physicalCleanup                              func() error
	cleanupDone                                  chan struct{}
	ownershipDone                                chan struct{}
	cleanupErr                                   error
	logf                                         func(string, ...any)
	newSink                                      func() (snapshot.ArtifactSink, error)
	directory                                    string
	captureIdentity                              memorycheckpoint.CaptureIdentity
	preparation                                  io.Closer
}

func checkpointMemoryRetention(req ctl.Request, opts RunOptions) (bool, error) {
	if req.CheckpointID == "" {
		return false, nil
	}
	if req.ResumeAfter {
		return false, errors.New("memory checkpoint cannot resume")
	}
	if !checkpointMemoryRetentionSupported(opts) {
		return false, errors.New("memory checkpoint requires retained memory holder capability")
	}
	if _, err := NormalizeCheckpointMode(opts.EnableCheckpoint, opts.CheckpointMode); err != nil {
		return false, err
	}
	if opts.CurrentRun != nil {
		if req.HostRetirement == nil {
			return false, errors.New("managed memory checkpoint requires a host retirement permit")
		}
		p := req.HostRetirement
		if err := p.Validate(); err != nil {
			return false, err
		}
		if p.SandboxID != opts.CurrentRun.SandboxID || p.InstanceID != opts.CurrentRun.InstanceID || p.RunID != opts.CurrentRun.RunID || p.CheckpointID != req.CheckpointID {
			return false, errors.New("snapshot: host retirement permit identity mismatch")
		}
	} else if req.HostRetirement != nil {
		return false, errors.New("snapshot: managed permit on standalone runtime")
	}
	return true, nil
}

func checkpointMemoryRetentionSupported(opts RunOptions) bool {
	if !opts.EnableCheckpoint || opts.memoryAsyncDisabled || opts.runtime == nil {
		return false
	}
	hooks := opts.runtime.hooks
	return hooks == nil || !hooks.Enabled() || (hooks.SupportsClientInstances() && hooks.CaptureScope() == nil)
}

func prepareCheckpointMemorySave(ctx context.Context, req ctl.Request, opts RunOptions, mfd *memory.Memfd, runDir string) (*checkpointMemorySave, error) {
	retain, err := checkpointMemoryRetention(req, opts)
	if err != nil || !retain {
		return nil, err
	}
	parents, external, err := checkpointMemoryParents(ctx, opts, false)
	if err != nil {
		return nil, fmt.Errorf("snapshot: memory history: %w", err)
	}
	executable, err := artifact.HolderExecutable(opts.runtime.spec.HolderExecutable)
	if err != nil {
		return nil, fmt.Errorf("snapshot holder executable: %w", err)
	}
	// Reject an SDK codec the child cannot reproduce before retaining the only
	// frozen source or publishing its capture record.
	storage := opts.checkpointStorage
	if storage == nil {
		storage, err = artifact.NewProcessStorageWithLocalAccess(opts.ManifestCfg, opts.CustomerKeyFn, opts.LocalCodec, opts.LocalRequired)
		if err != nil {
			return nil, err
		}
		defer storage.Close()
	}
	if err = storage.ValidateHolderStorage(); err != nil {
		return nil, err
	}
	// Validate the original writer and key policy before freezing or launching.
	newSink, err := checkpointMemorySink(ctx, opts)
	if err != nil {
		return nil, err
	}
	mid, err := resource.NewClientID()
	if err != nil {
		return nil, err
	}
	hid, err := resource.NewClientID()
	if err != nil {
		return nil, err
	}
	fd, err := memorycheckpoint.ReadOnlyMemfd(mfd.FD())
	if err != nil {
		return nil, err
	}
	hooks := opts.runtime.hooks
	revision, err := hooks.FreezeBudget(ctx)
	if err != nil {
		fd.Close()
		return nil, err
	}
	preparation, err := memorycheckpoint.LockPreparation(opts.checkpointDir, req.CheckpointID)
	if err != nil {
		hooks.AbortBudgetFreeze()
		fd.Close()
		return nil, err
	}
	save := &checkpointMemorySave{preparation: preparation, file: fd, hooks: hooks, parents: parents, external: external, memoryID: mid, holderID: hid, checkpointID: req.CheckpointID, executable: executable, revision: revision, cleanupDone: make(chan struct{}), ownershipDone: make(chan struct{}), logf: opts.memoryLogf, newSink: newSink}
	save.directory = opts.checkpointDir
	save.captureIdentity.Run = memorycheckpoint.RunIdentity{SandboxID: opts.SandboxID}
	if opts.CurrentRun != nil {
		save.captureIdentity.Run.InstanceID = opts.CurrentRun.InstanceID
		save.captureIdentity.Run.RunID = opts.CurrentRun.RunID
	}
	if req.HostRetirement != nil {
		save.captureIdentity.OperationID = req.HostRetirement.OperationID
	}
	if req.HostRetirement != nil && req.HostRetirement.DeferVMMExit && hooks.SupportsDeferredVMMExit() {
		opts.runtime.mu.Lock()
		save.deferredVMM = opts.runtime.vmmIdentity != nil
		opts.runtime.mu.Unlock()
	}
	return save, nil
}

// checkpointMemorySink fixes the encoding inputs before capture. The detached
// writer retains only immutable configuration and the resolved customer key,
// never the Runtime, ProcessStorage or a borrowed key-resolver closure.
func checkpointMemorySink(ctx context.Context, opts RunOptions) (func() (snapshot.ArtifactSink, error), error) {
	directory, sid, codec, required, logf := opts.checkpointDir, opts.SandboxID, opts.LocalCodec, opts.LocalRequired, opts.memoryLogf
	mode, err := NormalizeCheckpointMode(opts.EnableCheckpoint, opts.CheckpointMode)
	if err != nil {
		return nil, err
	}
	if mode != ctl.SnapshotModeBundle {
		return func() (snapshot.ArtifactSink, error) {
			return snapshot.NewFileSink(directory, sid, codec, required, logf), nil
		}, nil
	}
	if opts.ManifestCfg == nil || opts.CustomerKeyFn == nil {
		return nil, errors.New("checkpoint Bundle requires manifest configuration and customer key resolver")
	}
	cfg := *opts.ManifestCfg
	key, err := opts.CustomerKeyFn()
	if err != nil {
		return nil, fmt.Errorf("checkpoint Bundle customer key: %w", err)
	}
	admission, err := cfg.WriteAdmission(ctx)
	if err != nil {
		return nil, fmt.Errorf("checkpoint Bundle admission: %w", err)
	}
	newSink := func() (snapshot.ArtifactSink, error) {
		return snapshot.NewCheckpointBundleSink(directory, sid, &cfg, func() ([32]byte, error) { return key, nil }, admission, logf)
	}
	probe, err := newSink()
	if err != nil {
		return nil, err
	}
	if err := probe.Close(); err != nil {
		return nil, err
	}
	return newSink, nil
}

func (s *checkpointMemorySave) abort() error {
	if s == nil || s.committed.Load() {
		return nil
	}
	if s.hooks != nil {
		s.hooks.AbortBudgetFreeze()
	}
	var groupErr error
	if s.group != nil {
		groupErr = s.group.abort()
	}
	return errors.Join(groupErr, closeFrozenSource(s.file), s.releasePreparation())
}
func (s *checkpointMemorySave) releasePreparation() error {
	if s.preparation == nil {
		return nil
	}
	p := s.preparation
	s.preparation = nil
	return p.Close()
}
func (s *checkpointMemorySave) capture(opts RunOptions, parents []string, working bool) *snapshot.FrozenMemoryCapture {
	return &snapshot.FrozenMemoryCapture{
		Build: func(ctx context.Context, sink snapshot.ArtifactSink, configJSON, stateJSON, snapshotConfig []byte, view *memory.CaptureView) (sparse.Source, uint64, error) {
			cfg, err := snapshot.ParseConfig(snapshotConfig)
			if err != nil {
				return nil, 0, err
			}
			s.external = append([]string(nil), cfg.FromRefs...)
			top, _, err := snapshot.CaptureMemory(zeroReader{}, view, working)
			if err != nil {
				return nil, 0, err
			}
			if _, file := sink.(*snapshot.FileSink); file {
				if err = snapshot.ValidateMemoryPayload(ctx, top); err != nil {
					return nil, 0, err
				}
			}
			encoded, err := memorycheckpoint.EncodeMap(view)
			if err != nil {
				return nil, 0, err
			}
			mapSource, err := sparse.NewSource(bytes.NewReader(encoded), uint64(len(encoded)), nil)
			if err != nil {
				return nil, 0, err
			}
			mapRef, _, err := sink.AbsorbImageSource(ctx, mapSource)
			if err != nil {
				return nil, 0, err
			}
			s.descriptor = memorycheckpoint.Descriptor{Version: memorycheckpoint.Version, MemoryID: s.memoryID, CheckpointID: s.checkpointID, Size: view.Size, MapRef: mapRef, Parents: append([]string(nil), parents...), WorkingSet: working}
			// S contains only the exact index identity. Its size, map, parents and
			// working-set geometry live in the one immutable Holder record.
			source, err := snapshotfile.BuildLocalSource(configJSON, stateJSON, snapshotConfig, memorycheckpoint.Descriptor{Version: memorycheckpoint.ObjectVersion, MemoryID: s.memoryID})
			if err != nil {
				return nil, 0, err
			}
			var resident uint64
			for off := uint64(0); off < top.Size(); {
				run, err := top.RunAt(off, top.Size()-off)
				if err != nil {
					return nil, 0, err
				}
				if run.Kind() != sparse.Hole {
					resident += run.End() - off
				}
				off = run.End()
			}
			return source, resident, nil
		},
		Commit: func(out *snapshot.Outputs) error {
			sourceCID, controller := "", ""
			if s.managed() {
				sourceCID = s.hooks.ClientID()
				var err error
				controller, err = resource.CanonicalSocketPath(s.hooks.ControllerSocket())
				if err != nil {
					return err
				}
			}
			err := memorycheckpoint.CommitVersionedManagedObject(opts.checkpointDir, s.holderID, s.descriptor, s.file, out.SnapshotRef, out.SandboxRef, sourceCID, controller, s.external, s.captureIdentity)
			if err != nil {
				return err
			}
			s.committed.Store(true)
			opts.runtime.mu.Lock()
			opts.runtime.memorySave = s
			opts.runtime.mu.Unlock()
			preparationErr := s.releasePreparation()
			// A committed object cannot resume its writer or lose the only
			// frozen FD. Keep the Runtime charge and source until the child
			// proves independent ownership, including after launch failures.
			s.startUntilOwned(opts)
			close(s.ownershipDone)
			if preparationErr != nil {
				return errors.Join(snapshot.ErrFrozenMemoryCommitted, preparationErr)
			}
			return nil
		},
	}
}
func (s *checkpointMemorySave) startUntilOwned(opts RunOptions) {
	delay := 10 * time.Millisecond
	for {
		if err := s.start(opts); err == nil {
			return
		} else if s.logf != nil {
			s.logf("checkpoint memory: retry holder startup while retaining frozen source: %v", err)
		}
		time.Sleep(delay)
		delay = min(2*delay, time.Second)
	}
}

const holderRegistrationIdle = 30 * time.Second

// Only an explicit controller response can authorize aborting the child.
// A completed run advances a finite immutable layout, a heartbeat cannot.
type registrationWatch struct {
	lastAdvance  time.Time
	logicalBytes uint64
}

func (w *registrationWatch) shouldAbort(now time.Time, delta uint64, splitErr error) bool {
	if delta > 0 {
		w.lastAdvance = now
		w.logicalBytes += delta
	}
	var rejected *resource.ControllerError
	if !errors.As(splitErr, &rejected) {
		return false
	}
	return rejected.Reason == "split_not_committed" ||
		rejected.Reason == "holder_pending" && now.Sub(w.lastAdvance) >= holderRegistrationIdle
}

func (s *checkpointMemorySave) start(opts RunOptions) (retErr error) {
	storage := opts.checkpointStorage
	owned := false
	if storage == nil {
		var err error
		storage, err = artifact.NewProcessStorageWithLocalAccess(opts.ManifestCfg, opts.CustomerKeyFn, opts.LocalCodec, opts.LocalRequired)
		if err != nil {
			return err
		}
		owned = true
	}
	if owned {
		defer storage.Close()
	}
	mode, err := NormalizeCheckpointMode(opts.EnableCheckpoint, opts.CheckpointMode)
	if err != nil {
		return err
	}
	// CID identifies a process, not the memory object. A dead child's CID may
	// already be durably bound even if registration or readiness never returned.
	if s.process != nil && s.managed() {
		select {
		case <-s.process.Done():
			store, err := holder.NewStore(opts.checkpointDir)
			if err != nil {
				return err
			}
			probe, cancel := context.WithTimeout(context.Background(), time.Second)
			recovered, recoverErr := holder.RecoverReady(probe, store, s.captureIDs(), s.process.PID())
			cancel()
			if recoverErr == nil && recovered.Complete {
				return closeFrozenSource(s.file)
			}
			attempt, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			err = s.hooks.SplitMemory(attempt, s.holderID, s.revision)
			cancel()
			if err == nil {
				// The old H still covers the source until R physically finishes.
				// Finish under that existing responsibility, without another Split.
				return s.finishExitedHolder(storage, mode)
			}
			var rejected *resource.ControllerError
			if !errors.As(err, &rejected) || rejected.Reason != "split_not_committed" && rejected.Reason != "holder_pending" {
				// An unknown result must keep both the replay key and frozen FD.
				return err
			}
			fresh, err := resource.NewClientID()
			if err != nil {
				return err
			}
			s.holderID, s.process = fresh, nil
		default:
		}
	}
	args := []string{"--checkpoint-dir", opts.checkpointDir, "--checkpoint-mode", mode, "--json"}
	if s.group == nil {
		args = append(args, "--mem-from", "3", "--mem-ref", s.memoryID)
	}
	args, files, err := s.holderInputs(args)
	if err != nil {
		return err
	}
	if s.managed() {
		args = append(args, "--resource-ctl", s.hooks.ControllerSocket(), "--resource-id", s.holderID, "--resource-from", s.hooks.ClientID())
	}
	process := s.process
	var progress *os.File
	if process == nil {
		if s.managed() && s.group != nil && len(s.group.disks) != 0 {
			progress, err = holder.NewScanProgress()
			if err != nil {
				return err
			}
			defer progress.Close()
		}
		process, err = storage.StartHolderWithScanProgress(s.executable, args, files, os.Stderr, progress)
		if err != nil {
			return err
		}
		s.process = process
	}
	// A failed notification is not proof that its child has exited. Reuse
	// that exact child until recovery succeeds or the reaper proves exit.
	defer func() {
		select {
		case <-process.Done():
			if retErr != nil && !s.managed() {
				s.process = nil
			}
		default:
		}
	}()
	split := !s.managed()
	started := time.Now()
	watch := registrationWatch{lastAdvance: started}
	nextLog := started.Add(holderRegistrationIdle)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		ready, err := process.WaitReady(ctx)
		cancel()
		if err == nil {
			if ready.Directory != opts.checkpointDir || !ready.Complete && s.managed() && (ready.Provider == nil || ready.Provider.Ref != "@kuasar.holder."+s.holderID) {
				return holder.ErrConflict
			}
			// Receipt of complete bypasses Split. Otherwise ready proves the child
			// observed the durable Split and actually left the old run's scope.
			return closeFrozenSource(s.file)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			store, storeErr := holder.NewStore(opts.checkpointDir)
			if storeErr != nil {
				return errors.Join(err, storeErr)
			}
			probe, cancel := context.WithTimeout(context.Background(), time.Second)
			recovered, recoverErr := holder.RecoverReady(probe, store, s.captureIDs(), process.PID())
			cancel()
			if recoverErr == nil && (recovered.Complete || !s.managed() || recovered.Provider.Ref == "@kuasar.holder."+s.holderID) {
				return closeFrozenSource(s.file)
			}
			return errors.Join(err, recoverErr)
		}
		if !split {
			attempt, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			err = s.hooks.SplitMemory(attempt, s.holderID, s.revision)
			cancel()
			if err == nil {
				split = true
			} else {
				now := time.Now()
				abort := watch.shouldAbort(now, holder.DrainScanProgress(progress), err)
				if s.logf != nil && (abort || !now.Before(nextLog)) {
					s.logf("checkpoint memory: waiting for holder pid=%d elapsed=%s scanned_logical_bytes=%d idle=%s abort=%t: %v",
						process.PID(), now.Sub(started), watch.logicalBytes, now.Sub(watch.lastAdvance), abort, err)
					nextLog = now.Add(holderRegistrationIdle)
				}
				if abort {
					stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					cleanupErr := process.AbortUnregistered(stop)
					cancel()
					return errors.Join(err, cleanupErr)
				}
			}
		}
	}
}

// If the charged child dies before readiness, the producer still owns the
// original frozen FD. Localizing a duplicate in this process preserves the
// existing R/H cleanup dependency; launching a new resource owner would require
// a second debit from an already retiring R.
func (s *checkpointMemorySave) finishExitedHolder(storage *artifact.ProcessStorage, mode string) error {
	if s.group != nil {
		return s.finishExitedGroup(storage, mode)
	}
	file, err := memorycheckpoint.ReadOnlyMemfd(int(s.file.Fd()))
	if err != nil {
		return err
	}
	defer file.Close()
	owner, err := resource.NewClientID()
	if err != nil {
		return err
	}
	task, err := storage.HolderMemoryTask(s.directory, owner, s.memoryID, mode, file)
	if errors.Is(err, holder.ErrDeleting) || errors.Is(err, holder.ErrDeleted) {
		return closeFrozenSource(s.file)
	}
	if err != nil {
		return err
	}
	store, err := holder.NewStore(s.directory)
	if err != nil {
		return err
	}
	runtime, err := holder.NewRuntime(store, owner, []holder.Task{task}, false)
	if err != nil {
		return err
	}
	defer runtime.AbortStartup()
	if err = runtime.PrepareListener(); err != nil {
		return err
	}
	if err = runtime.PublishProvider(); err != nil && !errors.Is(err, holder.ErrDeleting) && !errors.Is(err, holder.ErrDeleted) {
		return err
	}
	if err = runtime.Run(); err != nil {
		return err
	}
	return closeFrozenSource(s.file)
}

func (s *checkpointMemorySave) managed() bool {
	return s.hooks != nil && s.hooks.Enabled()
}

type zeroReader struct{}

func closeFrozenSource(file *os.File) error {
	if file == nil {
		return nil
	}
	err := file.Close()
	if errors.Is(err, os.ErrClosed) {
		return nil
	}
	return err
}
func (zeroReader) ReadAt([]byte, int64) (int, error) {
	return 0, errors.New("metadata-only memory reader was used for payload")
}

// The runtime joins only its own physical cleanup and final responses. It
// never waits for a Holder's localization, readers, or resource Release.
func (r *Runtime) WaitMemorySave(ctx context.Context) error {
	r.mu.Lock()
	save, responses := r.memorySave, r.captureResponsesDone
	r.mu.Unlock()
	var err error
	if save != nil {
		select {
		case <-save.cleanupDone:
			err = save.cleanupErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if responses != nil {
		select {
		case <-responses:
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		}
	}
	return err
}
func HasRuntimeOwner(ctx context.Context) bool {
	_, ok := ctx.Value(runtimeOwnerKey{}).(*Runtime)
	return ok
}

// Publish the existing logical retirement boundary without joining old VMM
// destruction or the holder. The mutation does not settle any resource CID.
func (s *checkpointMemorySave) retire() error {
	if s == nil {
		return nil
	}
	return retryRetirementPublication(context.Background(), func() error {
		store, err := holder.NewStore(s.directory)
		if err != nil {
			return err
		}
		ids := []string{}
		if s.group != nil {
			ids = append(ids, s.group.manifest.ID)
		}
		if s.memoryID != "" {
			ids = append(ids, s.memoryID)
		}
		for _, id := range ids {
			record, err := store.Read(id)
			if err != nil {
				return err
			}
			if record.Deleted || record.Deleting {
				continue
			}
			err = store.Update(id, record.Owner, func(r *holder.Record) error { r.ExecutionRetired = true; return nil })
			if err != nil && !errors.Is(err, holder.ErrDeleting) && !errors.Is(err, holder.ErrDeleted) {
				return err
			}
		}
		return nil
	})
}

func destroyFrozenMemory(process processSignaler, lock *os.File, release func(), exited <-chan struct{}, stopBackends func(), logf func(string, ...any), afterKill ...func()) {
	// CH shutdown can run device work. A committed frozen backing permits no
	// further writer, so retire the already-paused VMM without resuming it.
	defer func() {
		if lock != nil {
			_ = lock.Close()
		}
		release()
	}()
	if process == nil || exited == nil {
		logf("checkpoint memory: missing frozen VMM owner")
		return
	}
	if err := process.Signal(syscall.SIGKILL); err != nil && !errors.Is(err, os.ErrProcessDone) {
		logf("checkpoint memory: retire VMM: %v", err)
	} else if stopBackends != nil {
		// The capture is committed and backend writes are already frozen.
		// Close services while the kernel destroys the old CH address space.
		// The UFFD reader itself remains until the normal joined cleanup.
		stopBackends()
		if len(afterKill) > 0 && afterKill[0] != nil {
			afterKill[0]()
		}
	}
	<-exited
}

func frozenRetirement(r *Runtime, process processSignaler, lock *os.File, release func(), exited <-chan struct{}, logf func(string, ...any)) func() error {
	return sync.OnceValue(func() error {
		r.markPhysicalRetirement()
		r.markExiting()
		if err := r.releaseCheckpointProducer(); err != nil {
			return err
		}
		r.mu.Lock()
		stopBackends := r.stopFrozenBackends
		resetTaps := r.resetFrozenTaps
		retire := r.retireFrozenRuntime
		save := r.memorySave
		r.mu.Unlock()
		ok := resetTaps == nil || resetTaps()
		// A successful reset is only an execution fence, not RAM release.
		// New proof and both negotiated capabilities are prerequisites.
		if !ok || save == nil || !save.deferredVMM || exited == nil ||
			!save.hooks.SupportsDeferredVMMExit() {
			retire = nil
		}
		// Join the complete asynchronous continuation, including the
		// lifecycle lock and mutation-gate release. Publish before signaling.
		done := make(chan struct{})
		if retire != nil {
			r.mu.Lock()
			save.chExited = done
			r.mu.Unlock()
		}
		go func() {
			defer close(done)
			destroyFrozenMemory(process, lock, release, exited, stopBackends, logf, retire)
		}()
		<-r.exitDone
		return r.exit.Err
	})
}

// Capture admission depends on this run's capability, never on an older
// holder's save progress. The diagnostic query still reports all generations.
func (h *SnapshotHandler) captureState(ctx context.Context, q ctl.CaptureStateQuery) (ctl.CaptureState, error) {
	state := ctl.CaptureState{LifecycleVersion: ctl.CheckpointLifecycleVersion, SandboxID: h.SandboxID}
	if h.CurrentRun != nil {
		state.InstanceID, state.RunID = h.CurrentRun.InstanceID, h.CurrentRun.RunID
	}
	if q.SandboxID != state.SandboxID || q.InstanceID != state.InstanceID || q.RunID != state.RunID {
		return state, errors.New("capture state requested for another runtime")
	}
	if err := ctx.Err(); err != nil {
		return state, err
	}
	if err := q.Validate(); err != nil {
		return state, err
	}
	if q.CheckpointID != "" {
		state.CheckpointID = q.CheckpointID
		state.RuntimeOutcome = h.checkpointRuntimeOutcome(q.CheckpointID)
		return state, nil
	}
	if q.ForCapture {
		if ready := h.checkpointOwnershipReady; ready != nil {
			select {
			case <-ready:
				if h.checkpointOwnershipErr != nil {
					return state, h.checkpointOwnershipErr
				}
			default:
				state.DisksPending = true
			}
		}
		if state.DisksPending && !q.NoWaitForPreviousMemorySave {
			if err := h.waitCheckpointOwnership(ctx); err != nil {
				return state, err
			}
			state.DisksPending = false
		}
		supported := checkpointMemoryRetentionSupported(RunOptions{EnableCheckpoint: h.EnableCheckpoint, runtime: h.runtime})
		state.RetentionSupported = &supported
		diskSupported := h.EnableCheckpoint && h.runtime != nil && (h.runtime.checkpointDirectoryOwner() != nil || h.runtime.spec.checkpointPlan.Following() != nil)
		state.DiskRetentionSupported = &diskSupported
		return state, nil
	}
	if h.CheckpointDir == "" {
		return state, nil
	}
	store, err := holder.NewStore(h.CheckpointDir)
	if err != nil {
		return state, err
	}
	records, err := store.Records()
	if err != nil {
		return state, err
	}
	for _, record := range records {
		if record.Origin.Kind == "memfd" && !record.Deleting && !record.Deleted && !record.Complete {
			state.Pending = true
			state.MemoryID, state.Epoch = record.ID, 1
			break
		}
	}
	return state, nil
}

func checkpointMemoryParents(ctx context.Context, opts RunOptions, working bool) (parents, external []string, err error) {
	if opts.MemoryBinding == nil {
		return nil, nil, nil
	}
	b := opts.MemoryBinding
	all := prependRef(b.SnapshotRef, b.FromRefs)
	parents, err = checkpointPrefix(ctx, all, b.RuntimeRef, b.RelativeDir, opts, true)
	if err == nil {
		parents, err = checkpointVersionParents(ctx, parents, opts)
	}
	if err != nil {
		return nil, nil, err
	}
	if len(parents) == 0 {
		external, err = memoryRefsForSnapshot(b)
	} else {
		external = append([]string(nil), all[len(parents):]...)
	}
	if err != nil {
		return nil, nil, err
	}
	// A portable working-set root preserves this round's W above one dirty H.
	// Reserve that H slot before preparing a holder or retaining resources;
	// internal local parents must not hide an eventual from_refs overflow.
	if working && len(parents) != 0 && len(external) >= snapshot.MaxMemoryFromRefs {
		return nil, nil, fmt.Errorf("snapshot from_refs exceeds %d entries: working-set history requires one entry", snapshot.MaxMemoryFromRefs)
	}
	if err := validateProspectiveMemoryConfig(external); err != nil {
		return nil, nil, err
	}
	return parents, external, nil
}

// The execution fence already happened. A transient metadata failure retries
// only its publication; it must not rerun capture, Split or physical teardown.
func retryRetirementPublication(ctx context.Context, publish func() error) error {
	for {
		err := publish()
		if err == nil {
			return nil
		}
		var pathError *os.PathError
		if !errors.As(err, &pathError) {
			return err
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(err, ctx.Err())
		case <-timer.C:
		}
	}
}
