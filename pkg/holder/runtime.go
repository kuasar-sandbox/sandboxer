package holder

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
)

// Task supplies the source-specific operations. Save returns only after the
// ordinary sink has produced and validated its exact output. It reserves all
// exclusive paths in Record before creation; Cleanup uses those recorded paths.
type Task struct {
	Record  Record
	Prepare func(context.Context) (fetch.Stream, Metadata, error)
	// Demand promotes an upstream metadata request without owning its lifetime.
	// It is independent of the sequential save admission queue.
	Demand    func(context.Context) error
	Save      func(context.Context, sparse.Source, Record) (Completion, fetch.Stream, error)
	Local     LocalOpener
	Cleanup   func(Record) error
	Permanent func(error) bool
	// Released runs after this member no longer owns its temporary source.
	Released func() error
}

var receiving = make(chan struct{}, 8)

type Runtime struct {
	Store          *Store
	Owner          string
	objects        map[string]*object
	claim          *Claim
	service        *Service
	once           sync.Once
	started        chan struct{}
	done           chan struct{}
	err            error
	Local, Pending int
}
type object struct {
	runtime    *Runtime
	task       Task
	ctx        context.Context
	cancel     context.CancelFunc
	mu         sync.Mutex
	deleteMu   sync.Mutex
	opening    chan struct{}
	openErr    error
	source     *live.SwitchingSource
	metadata   Metadata
	closed     bool
	changed    chan struct{}
	changeOnce sync.Once
	finished   chan struct{}
	err        error
	lastError  string
}

// NewRuntime fixes the entire task list and acquires creation rights before a
// Prepare callback may consume an upstream connection or inherited source.
func NewRuntime(store *Store, owner string, tasks []Task, explicit bool) (_ *Runtime, retErr error) {
	r := &Runtime{Store: store, Owner: owner, objects: map[string]*object{}, started: make(chan struct{}), done: make(chan struct{})}
	var records []Record
	for _, task := range tasks {
		if task.Record.Owner != owner || task.Local == nil || task.Prepare == nil || task.Save == nil || task.Cleanup == nil {
			return nil, ErrProtocol
		}
		if _, exists := r.objects[task.Record.ID]; exists {
			return nil, ErrConflict
		}
		previous, err := store.Read(task.Record.ID)
		if err == nil && !activatedOrigin(task.Record.Origin, previous.Origin) {
			return nil, ErrConflict
		}
		if err == nil && previous.Complete && !previous.Deleting {
			local, err := task.Local(context.Background(), previous)
			if err != nil {
				return nil, err
			}
			if local.Size() != previous.Metadata.Size {
				local.Close()
				return nil, ErrConflict
			}
			if err = local.Close(); err != nil {
				return nil, err
			}
			r.Local++
			continue
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		records = append(records, task.Record)
		ctx, cancel := context.WithCancel(context.Background())
		r.objects[task.Record.ID] = &object{runtime: r, task: task, ctx: ctx, cancel: cancel, changed: make(chan struct{}), finished: make(chan struct{})}
	}
	if len(records) == 0 {
		return r, nil
	}
	claim, err := store.Claim(records, explicit)
	if err != nil {
		return nil, err
	}
	r.claim = claim
	defer func() {
		if retErr != nil {
			claim.Close()
		}
	}()
	// Completion can win between the optimistic read and the nonblocking
	// claim. Reclassify under our writer ownership before activating sources.
	for id, object := range r.objects {
		latest, err := store.Read(id)
		if err != nil {
			return nil, err
		}
		if !latest.Complete {
			continue
		}
		local, err := object.task.Local(context.Background(), latest)
		if err != nil {
			return nil, err
		}
		valid := local.Size() == latest.Metadata.Size
		err = local.Close()
		if !valid {
			return nil, ErrConflict
		}
		if err != nil {
			return nil, err
		}
		object.cancel()
		delete(r.objects, id)
		if err = claim.Release(id); err != nil {
			return nil, err
		}
		r.Local++
	}
	r.Pending = len(r.objects)
	return r, nil
}

// Listen publishes providers only after the caller has completed any resource
// registration, Split and process-scope separation required for managed memfd.
// The listening socket itself may be prepared earlier with PrepareListener.
func (r *Runtime) PrepareListener() error {
	if r.Pending == 0 {
		return nil
	}
	if r.service != nil {
		return ErrConflict
	}
	service, err := Listen(r.Store, r.Owner, r)
	if err != nil {
		return err
	}
	r.service = service
	return nil
}
func (r *Runtime) PublishProvider() error {
	if r.Pending == 0 {
		return nil
	}
	if r.service == nil {
		return ErrUnavailable
	}
	p := r.service.Provider()
	var deletion error
	for id := range r.objects {
		if err := r.Store.Update(id, r.Owner, func(record *Record) error { record.Provider = &p; return nil }); err != nil {
			if errors.Is(err, ErrDeleting) || errors.Is(err, ErrDeleted) {
				// Deletion of one object must not suppress the retained objects'
				// providers. The caller still runs this batch to finish deletion.
				deletion = err
				continue
			}
			// Do not join a fatal error with a deletion error: callers may
			// explicitly tolerate deletion when deciding whether to emit ready.
			return err
		}
	}
	return deletion
}
func (r *Runtime) Provider() *Provider {
	if r.service == nil {
		return nil
	}
	p := r.service.Provider()
	return &p
}

func (o *object) ensure(ctx context.Context) (*live.SwitchingSource, Metadata, error) {
	o.mu.Lock()
	if o.closed || o.ctx.Err() != nil {
		o.mu.Unlock()
		return nil, Metadata{}, ErrUnavailable
	}
	if o.source != nil {
		source, m := o.source, o.metadata
		o.mu.Unlock()
		return source, m, nil
	}
	if o.opening == nil {
		o.opening = make(chan struct{})
		go o.initialize(o.opening)
	}
	done := o.opening
	o.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, Metadata{}, ctx.Err()
	case <-done:
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.source, o.metadata, o.openErr
}

// A nil result means an older provider or a non-disk source. Only a verified
// disk binding can opt into deferred lookup. Other sources keep their run list.
func diskPresence(ctx context.Context, source sparse.Source) ([]byte, error) {
	d, ok := source.(interface {
		PresenceBitmap(context.Context) ([]byte, error)
	})
	if !ok {
		return nil, nil
	}
	p, err := d.PresenceBitmap(ctx)
	if err != nil || p == nil {
		return nil, err
	}
	if err = validateDiskPresence(source.Size(), p); err != nil {
		return nil, err
	}
	return p, nil
}

func validateDiskPresence(size uint64, p []byte) error {
	n, err := diskPresenceBytes(size)
	if err != nil || uint64(len(p)) != n {
		return ErrProtocol
	}
	pages := size / diskPageSize
	if tail := pages % 8; tail != 0 && p[len(p)-1]>>tail != 0 {
		return ErrProtocol
	}
	return nil
}

func newHolderStream(ctx context.Context, origin Origin, m Metadata, stream fetch.Stream) (*live.SwitchingSource, error) {
	size, payload := m.Size, m.PayloadSize
	if origin.Kind == "live" && carrier.DiskRole(m.Role) {
		return live.NewSwitchingSource(live.Metadata{Ref: origin.Ref, Role: m.Role, Entry: m.Entry, Size: size, PayloadSize: payload}, stream)
	}
	if origin.Kind == "disk" && stream != nil {
		p, err := diskPresence(ctx, stream)
		if err != nil {
			return nil, err
		}
		if p != nil {
			if size != stream.Size() || payload != size {
				return nil, ErrConflict
			}
			return live.NewSwitchingDisk(stream, p)
		}
	}
	return live.NewSwitchingStream(size, payload, stream)
}

// Coverage is the same Hole vs. non-Hole invariant used by equalLayout.
// Never consult the old provider after disconnect or compare two views of
// the already-switched inner source.
func equalHolderLayout(ctx context.Context, origin Origin, a, b sparse.Source) error {
	if origin.Kind == "disk" {
		before, err := diskPresence(ctx, a)
		if err != nil {
			return err
		}
		if before != nil {
			after, err := diskPresence(ctx, b)
			if err != nil {
				return err
			}
			if a.Size() != b.Size() || !bytes.Equal(before, after) {
				return ErrConflict
			}
			return nil
		}
	}
	return equalLayout(live.Background(ctx), a, b)
}

func (o *object) initialize(done chan struct{}) {
	source, metadata, err := o.task.Prepare(o.ctx)
	if err == nil && (metadata.Validate() != nil || source == nil || source.Size() != metadata.Size) {
		err = ErrProtocol
	}
	var stable *live.SwitchingSource
	if err == nil {
		stable, err = newHolderStream(o.ctx, o.task.Record.Origin, metadata, source)
	}
	if err == nil {
		// Prepare has transferred ownership of the only frozen source. Retry
		// publication in place; never close it and call Prepare on a dead FD.
		for {
			err = o.runtime.Store.Update(o.task.Record.ID, o.runtime.Owner, func(r *Record) error {
				if r.Metadata != nil && *r.Metadata != metadata {
					return ErrConflict
				}
				r.Metadata = &metadata
				return nil
			})
			if err == nil || o.ctx.Err() != nil || !o.retry(err) {
				break
			}
		}
	}
	o.mu.Lock()
	if o.ctx.Err() != nil && err == nil {
		err = o.ctx.Err()
	}
	if err == nil {
		o.source, o.metadata = stable, metadata
	} else {
		o.mu.Unlock()
		if stable != nil {
			stable.Close()
			stable.WaitClosed()
		} else if source != nil {
			source.Close()
		}
		o.mu.Lock()
	}
	o.openErr = err
	close(done)
	o.mu.Unlock()
}
func (r *Runtime) Open(ctx context.Context, id string) (fetch.Stream, Metadata, error) {
	o := r.objects[id]
	if o == nil {
		return nil, Metadata{}, ErrUnavailable
	}
	o.mu.Lock()
	needsMetadata := o.source == nil
	o.mu.Unlock()
	if needsMetadata && o.task.Demand != nil {
		if err := o.task.Demand(ctx); err != nil {
			return nil, Metadata{}, err
		}
	}
	s, m, err := o.ensure(ctx)
	if err != nil {
		return nil, m, err
	}
	stream, err := s.Borrow()
	return stream, m, err
}

// SaveError remains observable while the frozen source is retained for retries,
// including when the filesystem cannot replace the durable error record.
func (r *Runtime) SaveError(id string) string {
	if o := r.objects[id]; o != nil {
		o.mu.Lock()
		defer o.mu.Unlock()
		return o.lastError
	}
	return ""
}

func (r *Runtime) Changed(id string) <-chan struct{} {
	if o := r.objects[id]; o != nil {
		return o.changed
	}
	return nil
}

func (o *object) finishSource() {
	o.mu.Lock()
	o.closed = true
	opening := o.opening
	o.mu.Unlock()
	if opening != nil {
		<-opening
	}
	o.mu.Lock()
	source := o.source
	o.mu.Unlock()
	if source != nil {
		source.Close()
		source.WaitClosed()
	}
}
func (o *object) retry(err error) bool {
	o.mu.Lock()
	changed := o.lastError != err.Error()
	o.lastError = err.Error()
	o.mu.Unlock()
	if changed {
		log.Printf("holder object %s: %v", o.task.Record.ID, err)
	}
	_ = o.runtime.Store.Update(o.task.Record.ID, o.runtime.Owner, func(r *Record) error { r.Error = err.Error(); return nil })
	if errors.Is(err, ErrProtocol) || errors.Is(err, ErrConflict) || errors.Is(err, ErrStale) || errors.Is(err, ErrDeleting) || errors.Is(err, ErrDeleted) || o.task.Permanent != nil && o.task.Permanent(err) {
		return false
	}
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-o.ctx.Done():
		return true
	case <-timer.C:
		return true
	}
}

// deletionWon recognizes only cancellation caused by this object's durable
// deletion intent. A source error cannot authorize deletion or hide a different
// permanent failure, even if it also wraps a deletion sentinel.
func (o *object) deletionWon(err error) bool {
	if !errors.Is(err, ErrDeleting) && !errors.Is(err, ErrDeleted) && !(errors.Is(err, context.Canceled) && o.ctx.Err() != nil) {
		return false
	}
	if errors.Is(err, ErrProtocol) || errors.Is(err, ErrConflict) || errors.Is(err, ErrStale) || errors.Is(err, ErrIntegrity) || o.task.Permanent != nil && o.task.Permanent(err) {
		return false
	}
	record, readErr := o.runtime.Store.Read(o.task.Record.ID)
	return readErr == nil && record.Owner == o.runtime.Owner && record.Deleting
}

func (o *object) retryWork(err error) bool {
	// Re-enter the main loop so it joins the source and finishes deletion.
	// initialize must still stop on these errors; it cannot finish deletion
	// while the worker is waiting for its completion signal.
	return o.deletionWon(err) || o.retry(err)
}

func (o *object) work() {
	defer close(o.finished)
	defer func() {
		o.cancel()
		o.mu.Lock()
		o.closed = true
		o.mu.Unlock()
		o.changeOnce.Do(func() { close(o.changed) })
		if o.runtime.service != nil {
			o.runtime.service.EndObject(o.task.Record.ID)
		}
		o.finishSource()
		if o.task.Released != nil {
			o.err = errors.Join(o.err, o.task.Released())
		}
		if o.runtime.claim != nil {
			o.err = errors.Join(o.err, o.runtime.claim.Release(o.task.Record.ID))
		}
	}()
	var complete *Completion
	var local fetch.Stream
	defer func() {
		if local != nil {
			local.Close()
		}
	}()
	for {
		record, err := o.runtime.Store.Read(o.task.Record.ID)
		if err != nil {
			if o.retryWork(err) {
				continue
			}
			o.err = err
			return
		}
		if record.Deleting {
			o.cancel()
			o.finishSource()
			if local != nil {
				local.Close()
				local = nil
			}
			for {
				err = o.runtime.Store.FinishDelete(record.ID, o.runtime.Owner, o.task.Cleanup)
				if err == nil {
					break
				}
				time.Sleep(time.Second)
			}
			o.changeOnce.Do(func() { close(o.changed) })
			return
		}
		if err := o.ctx.Err(); err != nil {
			// Delete may commit after the record read above and before cancel.
			if o.deletionWon(err) {
				continue
			}
			o.err = err
			return
		}
		if complete == nil {
			source, _, err := o.ensure(o.ctx)
			if err != nil {
				if !o.retryWork(err) {
					o.err = err
					return
				}
				o.mu.Lock()
				if o.source == nil && o.opening != nil {
					// ensure can return cancellation before initialize ends.
					// Preserve that signal until the source has actually closed.
					select {
					case <-o.opening:
						o.opening = nil
					default:
					}
				}
				o.mu.Unlock()
				continue
			}
			// Admission covers only the save pass. Source construction and all
			// foreground reads remain independent of this process-wide queue.
			select {
			case receiving <- struct{}{}:
			case <-o.ctx.Done():
				continue
			}
			record, err = o.runtime.Store.Read(record.ID)
			if err == nil {
				var done Completion
				done, local, err = o.task.Save(o.ctx, source, record)
				if err == nil {
					complete = &done
				}
			}
			<-receiving
			if err != nil {
				if local != nil {
					local.Close()
					local = nil
				}
				if o.retryWork(err) {
					continue
				}
				o.err = err
				return
			}
		}
		// Validate the ordinary local reader before making completion visible.
		// This compares layout metadata, never rereads payload bytes. Once Save
		// succeeds, a retry may reopen its output but cannot repeat the save.
		if local == nil {
			candidate := record
			candidate.Complete = true
			candidate.LocalRef, candidate.Evidence = complete.Ref, complete.Evidence
			candidate.Provider = &Provider{Ref: complete.Ref}
			local, err = o.task.Local(o.ctx, candidate)
			if err != nil {
				if o.retryWork(err) {
					continue
				}
				o.err = err
				return
			}
		}
		if err = equalHolderLayout(o.ctx, record.Origin, o.source, local); err != nil {
			o.err = err
			return
		}
		// From this point retries only publish the known result; a failed
		// record replacement must never cause another source download/dump.
		if err = o.runtime.Store.Commit(record.ID, o.runtime.Owner, *complete); err != nil {
			if errors.Is(err, ErrDeleting) || errors.Is(err, ErrDeleted) {
				continue
			}
			if o.retryWork(err) {
				continue
			}
			o.err = err
			return
		}
		if err == nil {
			err = o.source.SwitchLocal(local)
			if err == nil {
				local = nil
			}
		}
		if err != nil {
			o.err = err
			return
		}
		o.changeOnce.Do(func() { close(o.changed) })
		o.source.WaitRemoteDrained()
		return
	}
}

// Run owns final transport and I/O shutdown. Signal handling is outside this
// loop: a graceful signal does not invent a deletion intent for retained data.
func (r *Runtime) Run() error {
	r.once.Do(func() {
		close(r.started)
		go func() {
			var workers sync.WaitGroup
			for _, o := range r.objects {
				workers.Add(1)
				go func() { defer workers.Done(); o.work() }()
			}
			workers.Wait()
			if r.service != nil {
				r.service.Close()
			}
			for _, o := range r.objects {
				o.cancel()
				o.finishSource()
				r.err = errors.Join(r.err, o.err)
			}
			if r.claim != nil {
				r.err = errors.Join(r.err, r.claim.Close())
			}
			close(r.done)
		}()
	})
	<-r.done
	return r.err
}
func (r *Runtime) Delete(ctx context.Context, id string) error {
	o := r.objects[id]
	if o == nil {
		return ErrUnavailable
	}
	o.deleteMu.Lock()
	defer o.deleteMu.Unlock()
	record, err := r.Store.Read(id)
	if err != nil {
		return err
	}
	if !record.Deleting || record.Owner != r.Owner {
		return ErrConflict
	}
	o.cancel()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-o.finished:
	}
	record, err = r.Store.Read(id)
	if err != nil {
		return err
	}
	if !record.Deleted {
		o.finishSource()
		if err = r.Store.FinishDelete(id, r.Owner, o.task.Cleanup); err != nil {
			return errors.Join(o.err, fmt.Errorf("holder deletion: %w", err))
		}
	}
	return nil
}

// AbortStartup is valid only before Run and before a managed Split is known to
// have committed. Managed wrappers resolve ambiguous resource results first.
func (r *Runtime) AbortStartup() error {
	select {
	case <-r.started:
		return ErrConflict
	default:
	}
	if r.service != nil {
		r.service.Close()
	}
	for _, o := range r.objects {
		o.cancel()
		o.finishSource()
	}
	if r.claim != nil {
		return r.claim.Close()
	}
	return nil
}

// PrepareSources validates every pending member before a whole capture becomes readable.
func (r *Runtime) PrepareSources(ctx context.Context) error {
	for _, o := range r.objects {
		if _, _, err := o.ensure(ctx); err != nil {
			return err
		}
	}
	return nil
}
