package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
)

type liveBindAttempt struct {
	intent              string
	run                 string
	slot                int
	generation          uint64
	committedGeneration uint64
	done                chan struct{}
	committed           bool
	err                 error
	owner               *artifact.LiveOwner
	request             BindDiskRequest
	bindings            map[string]string
}

// The reader can still be dropping its open guard when Close returns.
// Retry only transient holder contention, outside the capture gate.
func retirePrivateBind(storage *artifact.ProcessStorage, directory, sandboxID string, owner *artifact.LiveOwner) error {
	c := artifact.Checkpoint{Directory: directory, SandboxID: sandboxID, Retain: []artifact.CheckpointSource{}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		err := storage.CleanupHolderTasks(ctx, c)
		if err == nil {
			break
		}
		if !errors.Is(err, artifact.ErrCheckpointMemoryReadersBusy) && !errors.Is(err, holder.ErrInUse) {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	// An automatic launch must never overwrite a deletion tombstone.
	// Keep the retired records together and vacate the canonical attempt
	// path before releasing the reservation. Reset looks up that exact path.
	if owner != nil {
		if err := owner.Wait(ctx); err != nil {
			return err
		}
	}
	return os.Rename(directory, filepath.Join(filepath.Dir(directory), ".retired-"+ctl.NewBindAttemptID()))
}

func absentLiveBind(intent, run string) *liveBindAttempt {
	fenced := &liveBindAttempt{intent: intent, run: run, slot: -1, done: make(chan struct{}), err: ctl.ErrDiskNotFound}
	close(fenced.done)
	return fenced
}

// A delayed close can outlive the bind RPC. The caller still owns an opsWG
// slot and fences the attempt ID against reuse before releasing its slot.
// Runtime shutdown joins this worker before releasing checkpoint storage.
func (r *Runtime) retryPrivateBindCleanup(storage *artifact.ProcessStorage, directory string) {
	r.opsWG.Go(func() {
		for delay := 100 * time.Millisecond; ; delay = min(2*delay, time.Second) {
			select {
			case <-r.lifeCtx.Done():
				return
			case <-time.After(delay):
			}
			r.mu.Lock()
			running := r.state == runtimeRunning
			r.mu.Unlock()
			if !running {
				return
			}
			ctx, cancel := context.WithTimeout(r.lifeCtx, 5*time.Second)
			err := storage.CleanupHolderTasks(ctx, artifact.Checkpoint{Directory: directory, SandboxID: r.sandboxID, Retain: []artifact.CheckpointSource{}})
			cancel()
			if err == nil {
				return
			}
			if _, statErr := os.Lstat(directory); os.IsNotExist(statErr) {
				return
			}
		}
	})
}

func liveBindIntent(req BindDiskRequest) (string, error) {
	req.AttemptID, req.ExpectedRunID, req.ReconcileOnly = "", "", false
	req.LiveFrom = slices.Clone(req.LiveFrom)
	for i := range req.LiveFrom {
		if req.LiveFrom[i].Endpoint != "" {
			e, err := live.ParseEndpoint(req.LiveFrom[i].Endpoint)
			if err != nil {
				return "", err
			}
			req.LiveFrom[i].Endpoint = e.String()
		}
	}
	data, err := json.Marshal(req)
	return string(data), err
}

// Wait only for the existing capture gate. Network work is never inside it.
func (r *Runtime) enterLiveCommit(ctx context.Context) error {
	if err := r.lifeCtx.Err(); err != nil {
		return err
	}
	return r.diskSnapshot.capture.enterLive(ctx, false)
}

// BindDiskWithFiles borrows the caller's originals and shares ordinary slot
// writer installation. An operation reserves a slot, prepares outside capture,
// and merges only that slot into the latest topology on commit.
func (r *Runtime) BindDiskWithFiles(ctx context.Context, req BindDiskRequest, files []*os.File) (retErr error) {
	if !req.IsLive() && len(files) == 0 {
		return r.BindDisk(ctx, req)
	}
	if req.AttemptID == "" && !req.ReconcileOnly {
		req.AttemptID = ctl.NewBindAttemptID()
	}
	if err := req.ValidateLive(len(files)); err != nil {
		return err
	}
	if err := live.ValidateFDs(files); err != nil {
		return fmt.Errorf("%w: %w", ctl.ErrDiskInvalid, err)
	}
	var err error
	req.Disk, err = req.Disk.NormalizeCreate()
	if err != nil {
		return err
	}
	intent, err := liveBindIntent(req)
	if err != nil {
		return err
	}
	if err := r.beginOperation(); err != nil {
		return err
	}
	defer r.opsWG.Done()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(r.lifeCtx, cancel)
	defer stop()
	if r.diskSnapshot != nil && r.diskSnapshot.sentry != nil {
		return fmt.Errorf("%w: gvisor does not support Live disk binding", ctl.ErrDiskUnsupported)
	}
	if !r.spec.EnableCheckpoint || (r.checkpointDirectoryOwner() == nil && r.spec.checkpointPlan.Following() == nil) {
		return fmt.Errorf("%w: Live bind requires checkpoint ownership", ctl.ErrDiskUnsupported)
	}
	if r.diskSnapshot == nil || r.diskBackends == nil || r.diskStorage == nil {
		return fmt.Errorf("%w: slot owner unavailable", ctl.ErrDiskUnsupported)
	}
	runID := r.RunID()
	if req.ExpectedRunID != "" && req.ExpectedRunID != runID {
		return fmt.Errorf("%w: expected run changed", ctl.ErrDiskConflict)
	}
	h := r.diskSnapshot
	if err := h.waitCheckpointOwnership(ctx); err != nil {
		return err
	}
	if err := h.capture.begin(); err != nil {
		return fmt.Errorf("%w: %w", ctl.ErrDiskBusy, err)
	}
	if req.ReconcileOnly {
		// Serialize the negative answer with intent registration. Without a
		// tombstone a delayed original could commit after the caller reconnects.
		old := r.liveBindAttempts[req.AttemptID]
		if old == nil {
			if r.liveBindAttempts == nil {
				r.liveBindAttempts = map[string]*liveBindAttempt{}
			}
			r.liveBindAttempts[req.AttemptID] = absentLiveBind(intent, runID)
			h.capture.finish(false)
			return ctl.ErrDiskNotFound
		}
		if old.run != runID || old.intent != intent {
			h.capture.finish(false)
			return ctl.ErrDiskConflict
		}
		select {
		case <-old.done:
			if old.committed && r.diskInventory[old.slot].generation != old.committedGeneration {
				h.capture.finish(false)
				return ctl.ErrDiskConflict
			}
		default:
			h.capture.finish(false)
			return ctl.ErrDiskPending
		}
	}
	if old := r.liveBindAttempts[req.AttemptID]; old != nil {
		h.capture.finish(false)
		if old.run != runID || old.intent != intent {
			return fmt.Errorf("%w: attempt intent changed", ctl.ErrDiskConflict)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-old.done:
		}
		if old.committed && errors.Is(old.err, ctl.ErrDiskPending) && r.spec.CurrentRun != nil {
			if err := r.enterLiveCommit(ctx); err != nil {
				return err
			}
			defer h.capture.finish(false)
			if r.diskInventory[old.slot].generation != old.committedGeneration {
				return fmt.Errorf("%w: committed slot generation changed", ctl.ErrDiskConflict)
			}
			if err := syncDiskDirectory(r.checkpointDirectoryOwner().Directory); err != nil {
				return fmt.Errorf("%w: disk published, current-run directory sync pending: %w", ctl.ErrDiskPending, err)
			}
			return nil
		}
		return old.err
	}
	ordinal := slices.IndexFunc(r.diskInventory, func(d diskEntry) bool { return d.Name == req.SlotName })
	if ordinal < 0 {
		h.capture.finish(false)
		return fmt.Errorf("%w: unknown slot", ctl.ErrDiskNotFound)
	}
	entry := r.diskInventory[ordinal]
	if !entry.reserved {
		h.capture.finish(false)
		return fmt.Errorf("%w: disk is not a slot", ctl.ErrDiskUnsupported)
	}
	if entry.liveAttempt != "" {
		h.capture.finish(false)
		return fmt.Errorf("%w: slot is reserved", ctl.ErrDiskBusy)
	}
	var prior *liveBindAttempt
	if entry.State != diskUnbound {
		for _, old := range r.liveBindAttempts {
			if old.committed && old.slot == ordinal && old.run == runID && old.request.Disk.Identity() == req.Disk.Identity() {
				prior = old
				break
			}
		}
		if prior == nil {
			h.capture.finish(false)
			return fmt.Errorf("%w: slot is bound to another intent", ctl.ErrDiskConflict)
		}
	}
	// Disk identity excludes size. Check an explicit assertion against
	// both fixed slots and installed writers before any (re)connection.
	if entry.SizeBytes != nil && req.Disk.Size != nil && *entry.SizeBytes != *req.Disk.Size {
		h.capture.finish(false)
		return fmt.Errorf("%w: slot %s requires %d bytes, requested %d", ctl.ErrDiskCapacity, entry.Name, *entry.SizeBytes, *req.Disk.Size)
	}
	locations, err := mergeDiskLocations(r.diskLaunch.RefLocations, req.RefLocations)
	if err != nil {
		h.capture.finish(false)
		return err
	}
	initial := r.spec.checkpointPlan
	baseAccess := r.diskStorage
	r.mu.Lock()
	liveOwners := append(slices.Clone(r.liveBindOwners), r.liveOwner)
	r.mu.Unlock()
	attempt := &liveBindAttempt{intent: intent, run: runID, slot: ordinal, generation: entry.generation, done: make(chan struct{}), request: req}
	if r.liveBindAttempts == nil {
		r.liveBindAttempts = map[string]*liveBindAttempt{}
	}
	r.liveBindAttempts[req.AttemptID] = attempt
	r.diskStateMu.Lock()
	r.diskInventory[ordinal].liveAttempt = req.AttemptID
	r.diskStateMu.Unlock()
	h.capture.finish(false)
	var privateDir string
	defer func() {
		var deferred bool
		// Closing the owner leaves an independent holder running. Retire
		// only a private, never imported receiver before advertising absence.
		// Do not hold the capture gate during cancellation or cleanup.
		if !attempt.committed {
			if attempt.owner != nil {
				retErr = errors.Join(retErr, attempt.owner.Close())
			}
			if privateDir != "" {
				if err := retirePrivateBind(baseAccess, privateDir, r.sandboxID, attempt.owner); err != nil {
					retErr = errors.Join(retErr, err)
					deferred = true
					r.retryPrivateBindCleanup(baseAccess, privateDir)
				}
			}
		}
		// Joining this attempt cannot race retirement: opsWG includes this cleanup.
		_ = h.capture.enterLive(context.Background(), true)
		if !attempt.committed {
			if r.diskInventory[ordinal].liveAttempt == req.AttemptID {
				r.diskStateMu.Lock()
				r.diskInventory[ordinal].liveAttempt = ""
				r.diskStateMu.Unlock()
			}
			if deferred {
				// Reconciliation may confirm absence, but a replay must
				// never reopen a directory owned by the cleanup worker.
				r.liveBindAttempts[req.AttemptID] = absentLiveBind(intent, runID)
			} else {
				delete(r.liveBindAttempts, req.AttemptID)
			}
		}
		attempt.err = retErr
		if attempt.committed {
			attempt.committedGeneration = r.diskInventory[ordinal].generation
		}
		close(attempt.done)
		h.capture.finish(false)
	}()
	inputs := make([]live.Input, 0, len(req.LiveFrom))
	borrowed := map[int]*os.File{}
	known := map[string]string{}
	reconnect := map[*artifact.LiveOwner][]artifact.LiveReconnect{}
	for _, item := range req.LiveFrom {
		var endpoint live.Endpoint
		var file *os.File
		if item.FDIndex != nil {
			index := int(*item.FDIndex)
			endpoint = live.Endpoint{Network: "fd", FD: index}
			file = files[index]
		} else {
			endpoint, err = live.ParseEndpoint(item.Endpoint)
			if err != nil {
				return err
			}
		}
		id := item.BindingID
		if prior != nil {
			oldID := prior.bindings[item.Source]
			if oldID == "" || (id != "" && id != oldID) {
				return fmt.Errorf("%w: retry source binding changed", ctl.ErrDiskConflict)
			}
			id = oldID
		}
		if id == "" {
			inputs = append(inputs, live.Input{Source: item.Source, Endpoint: endpoint})
			if file != nil {
				borrowed[endpoint.FD] = file
			}
			continue
		}
		known[item.Source] = id
		for _, owner := range liveOwners {
			if owner == nil {
				continue
			}
			if actual, ok := owner.BindingID("b" + id); ok && actual == id {
				reconnect[owner] = append(reconnect[owner], artifact.LiveReconnect{Source: "b" + id, BindingID: id, Endpoint: endpoint, File: file})
				break
			}
		}
	}
	if prior != nil && len(known) != len(prior.bindings) {
		return fmt.Errorf("%w: retry source set changed", ctl.ErrDiskConflict)
	}
	// Validate saved identities before acquiring a new connection. Addresses and
	// caller aliases alone never authorize reuse of another operation's binding.
	if _, err := baseAccess.WithLiveBindings(known); err != nil {
		return fmt.Errorf("%w: %w", ctl.ErrDiskConflict, err)
	}
	access := baseAccess
	if len(inputs) != 0 {
		directory := filepath.Join(r.checkpointDirectoryOwner().Directory, ".live", "binds", req.AttemptID)
		var refs []string
		for _, raw := range append([]string{req.Disk.Base}, req.Disk.BaseFromRefs...) {
			ref, parseErr := manifest.ParseRef(raw)
			if parseErr != nil || ref.Scheme != manifest.RefSchemeLive {
				continue
			}
			for _, input := range inputs {
				if ref.Source == input.Source {
					refs = append(refs, raw)
					break
				}
			}
		}
		if err := os.MkdirAll(filepath.Dir(directory), 0700); err != nil {
			return err
		}
		if err := os.Mkdir(directory, 0700); err == nil {
			privateDir = directory
		} else if !os.IsExist(err) {
			return err
		}
		owner, err := baseAccess.NewLiveOwner(context.Background(), artifact.LiveOptions{Directory: directory, Owner: r.sandboxID, Mode: r.spec.CheckpointMode, EnableCheckpoint: true, Inputs: inputs, Files: borrowed, Refs: refs, Executable: r.spec.HolderExecutable})
		if err != nil {
			return err
		}
		attempt.owner = owner
		access = baseAccess.WithLiveOwner(owner)
	}
	access, err = access.WithLiveBindings(known)
	if err != nil {
		return err
	}
	var groups []artifact.LiveReconnectGroup
	for owner, requests := range reconnect {
		groups = append(groups, artifact.LiveReconnectGroup{Owner: owner, Inputs: requests})
	}
	// New owners have already reserved their entire FD batch without sending
	// bytes. ReconnectLive reserves all remaining replacement FDs before auth.
	if err := artifact.ReconnectLive(ctx, groups); err != nil {
		return err
	}
	enter := func() (config.RefLocations, func(), error) {
		if attempt.owner != nil {
			if err := attempt.owner.Seal(ctx, r.spec.RuntimeRoot); err != nil {
				return nil, nil, err
			}
		}
		attempt.bindings = make(map[string]string, len(req.LiveFrom))
		for _, input := range req.LiveFrom {
			id := known[input.Source]
			if id == "" && attempt.owner != nil {
				id, _ = attempt.owner.BindingID(input.Source)
			}
			if id == "" {
				return nil, nil, fmt.Errorf("%w: unauthenticated Live source %q", ctl.ErrDiskInvalid, input.Source)
			}
			attempt.bindings[input.Source] = id
		}
		if err := r.enterLiveCommit(ctx); err != nil {
			return nil, nil, err
		}
		leave := func() { h.capture.finish(false) }
		current := r.diskInventory[ordinal]
		if current.liveAttempt != req.AttemptID || current.generation != attempt.generation || current.State != entry.State || r.RunID() != attempt.run {
			leave()
			return nil, nil, fmt.Errorf("%w: slot or run changed during preparation", ctl.ErrDiskConflict)
		}
		next, err := mergeDiskLocations(r.diskLaunch.RefLocations, req.RefLocations)
		if err != nil {
			leave()
			return nil, nil, err
		}
		if err := access.RetainLiveAccess(r.checkpointDirectoryOwner()); err != nil {
			leave()
			return nil, nil, err
		}
		privateDir = "" // Published bindings now belong to checkpoint GC.
		// Import only the exact saved identities for subsequent capture/restore.
		view, closer, err := r.diskStorage.OpenCheckpointLiveAccess(context.Background(), r.checkpointDirectoryOwner().Directory)
		if err != nil {
			leave()
			return nil, nil, err
		}
		r.diskStorage = view
		h.Storage = view
		if closer != nil {
			r.liveBindAccess = append(r.liveBindAccess, closer)
		}
		return next, leave, nil
	}
	if prior != nil {
		next, leave, err := enter()
		if err != nil {
			return err
		}
		if !maps.Equal(r.diskLaunch.RefLocations, next) {
			if err = r.retainSlotLocations(ctx, next); err != nil && !errors.Is(err, artifact.ErrCurrentMetadataPublished) {
				leave()
				return err
			}
		}
		r.diskLaunch.RefLocations, h.RefLocations = next, next
		r.diskStateMu.Lock()
		r.diskInventory[ordinal].liveAttempt = ""
		r.diskStateMu.Unlock()
		attempt.committed = true
		leave()
	} else {
		if err := r.publishDiskSlotWithAccess(ctx, entry, req.Disk, locations, access, initial, enter); err != nil {
			return err
		}
		_ = h.capture.enterLive(context.Background(), true)
		attempt.committed = true
		h.capture.finish(false)
	}
	// Installation completed before control cancellation can reach this owner.
	if attempt.owner != nil {
		r.mu.Lock()
		r.liveBindOwners = append(r.liveBindOwners, attempt.owner)
		r.mu.Unlock()
	}
	if r.spec.CurrentRun != nil {
		if err := syncDiskDirectory(r.checkpointDirectoryOwner().Directory); err != nil {
			return fmt.Errorf("%w: disk published, current-run directory sync pending: %w", ctl.ErrDiskPending, err)
		}
	}
	return nil
}
