package artifact

import (
	"context"
	"errors"
	"io"
	"math"
	"sync"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

// Declare retains a known cold layer without waiting for its REGISTER/layout.
// A foreground Open promotes the same entry immediately, independently of the
// bounded metadata and receive queues. Descriptor discovery retains its scope.
func (o *LiveOwner) Declare(ref manifest.Ref, inherited string) error {
	name := ref.Source
	if name == "" {
		name = inherited
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed || o.closing {
		return io.ErrClosedPipe
	}
	o.jobs.Add(1)
	defer o.jobs.Done()
	id := o.record.Aliases[name]
	if ref.Scheme != manifest.RefSchemeLive || id == "" {
		return errors.New("Live cold layer has no exact source binding: " + name)
	}
	key := liveObjectKey(id, ref)
	saved := o.record.Entries[key]
	if saved != nil {
		if saved.Released {
			return errors.New("Live cold layer dependency was released")
		}
		if saved.Received != nil {
			if err := VerifyLiveReuse(*saved.Received, ref, o.key); err != nil {
				return err
			}
		} else if saved.Input != ref.Service().String() {
			return errors.New("Live cold layer constraint differs from retained binding")
		}
	} else {
		if o.sealed || o.sealDone != nil || o.readOnly {
			return errors.New("Live cold layer is outside the retained closure")
		}
		saved = &liveEntryRecord{Binding: id, Input: ref.Service().String(), Source: name, QueuedAt: time.Now().UnixNano()}
		o.record.Entries[key] = saved
		if err := o.saveLocked(); err != nil {
			delete(o.record.Entries, key)
			return err
		}
	}
	if o.closed || o.closing {
		return io.ErrClosedPipe
	}
	if o.entries[key] != nil || o.readOnly {
		return nil
	}
	entry := &liveEntry{ready: make(chan struct{}), done: make(chan struct{}), demand: make(chan struct{})}
	o.entries[key] = entry
	o.jobs.Add(1)
	go func() {
		defer o.jobs.Done()
		select {
		case o.metadataWorkers <- struct{}{}:
			defer func() { <-o.metadataWorkers }()
		case <-o.jobCtx.Done():
			o.mu.Lock()
			if !entry.started {
				entry.started, entry.err = true, o.jobCtx.Err()
				close(entry.ready)
				close(entry.done)
			}
			o.mu.Unlock()
			return
		}
		o.mu.Lock()
		if entry.started {
			o.mu.Unlock()
			return
		}
		entry.started = true
		o.jobs.Add(1)
		o.mu.Unlock()
		go o.openEntry(key, id, name, ref.Service(), entry)
		<-entry.ready
	}()
	return nil
}

// A demand joins the same coalesced registration, so it promotes queued layout
// without waiting for a metadata worker or creating another receiving writer.
func openLiveEntry(ctx context.Context, group *live.Group, ref string, demand <-chan struct{}) (*live.RemoteSource, error) {
	if demand == nil {
		return group.Open(ctx, ref, false)
	}
	select {
	case <-demand:
		return group.Open(ctx, ref, false)
	default:
	}
	background, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct {
		source *live.RemoteSource
		err    error
	}
	done := make(chan result, 1)
	go func() { source, err := group.Open(background, ref, true); done <- result{source, err} }()
	select {
	case opened := <-done:
		return opened.source, opened.err
	case <-demand:
		source, err := group.Open(ctx, ref, false)
		cancel()
		opened := <-done
		if opened.source != nil {
			opened.source.Close()
		}
		return source, err
	}
}

type deferredLiveDiskKey struct{}

// WithDeferredLiveDisk lets a layered reader defer a cold lower whose expected
// disk size is already fixed by its top layer. Actual size and role are checked
// before any bytes or sparse runs from that lower can reach the Guest.
func WithDeferredLiveDisk(ctx context.Context, size int64) context.Context {
	return context.WithValue(ctx, deferredLiveDiskKey{}, size)
}

func (s *ProcessStorage) deferredLiveDisk(ctx context.Context, ref manifest.Ref, size int64) (fetch.Stream, error) {
	if size <= 0 || uint64(size) > math.MaxInt64 {
		return nil, errors.New("invalid deferred Live disk size")
	}
	stream, err := s.DeferLiveLayer(ctx, ref, uint64(size), func(ctx context.Context) (fetch.Stream, error) {
		stream, _, err := s.OpenLive(ctx, ref)
		if err != nil {
			return nil, err
		}
		meta := stream.(interface{ Metadata() live.Metadata }).Metadata()
		if meta.Role != "E" && meta.Role != "overlay" {
			return nil, errors.Join(errors.New("Live lower is not a writable disk layer"), stream.Close())
		}
		if meta.Role == "E" {
			stream, _, err = sandboxfile.PayloadIfSandbox(ctx, stream, true)
		}
		return stream, err
	})
	if err == nil {
		stream.(*deferredLiveDisk).disk = true
	}
	return stream, err
}

// DeferLiveLayer registers reception responsibility now and opens a typed cold
// lower only when read. The caller supplies the same strict role decoder used
// for its eager path. The known top-level capacity is checked before exposure.
func (s *ProcessStorage) DeferLiveLayer(ctx context.Context, ref manifest.Ref, size uint64, open func(context.Context) (fetch.Stream, error)) (fetch.Stream, error) {
	if s == nil || ref.Scheme != manifest.RefSchemeLive || size == 0 || size > math.MaxInt64 || open == nil {
		return nil, errors.New("invalid deferred Live layer")
	}
	name := s.liveSourceName(ref)
	ref.Source = name
	known := false
	if s.liveOwner != nil {
		s.liveOwner.mu.Lock()
		known = s.liveOwner.record.Aliases[name] != ""
		s.liveOwner.mu.Unlock()
		if known {
			if err := s.liveOwner.Declare(ref, s.liveScope); err != nil {
				return nil, err
			}
		}
	}
	if !known && s.liveImports != nil {
		s.liveImports.mu.Lock()
		_, known = s.liveImports.index[name]
		s.liveImports.mu.Unlock()
	}
	if !known && s.liveBorrowed[name] != nil {
		known = true
	}
	if !known {
		return nil, errors.New("Live cold layer has no exact source binding: " + name)
	}
	life, cancel := context.WithCancel(ctx)
	return &deferredLiveDisk{ctx: life, cancel: cancel, ready: make(chan struct{}), opener: open, size: size}, nil
}

// DeferLiveDiskBase preserves DiskV1's existing rule that an older pure layer
// may be smaller than the top. Its absent tail stays transparent to lower layers.
func (s *ProcessStorage) DeferLiveDiskBase(ctx context.Context, ref manifest.Ref, capacity uint64, open func(context.Context) (fetch.Stream, error)) (fetch.Stream, error) {
	stream, err := s.DeferLiveLayer(ctx, ref, capacity, open)
	if err == nil {
		stream.(*deferredLiveDisk).allowSmaller = true
	}
	return stream, err
}

type deferredLiveDisk struct {
	ctx          context.Context
	cancel       context.CancelFunc
	ready        chan struct{}
	opener       func(context.Context) (fetch.Stream, error)
	disk         bool
	size         uint64
	once         sync.Once
	mu           sync.Mutex
	closed       bool
	stream       fetch.Stream
	err          error
	allowSmaller bool
}

func (s *deferredLiveDisk) Size() uint64          { return s.size }
func (s *deferredLiveDisk) LiveDiskPayload() bool { return s.disk }
func (s *deferredLiveDisk) open(ctx context.Context) (fetch.Stream, error) {
	s.once.Do(func() {
		go func() {
			defer close(s.ready)
			stream, err := s.opener(s.ctx)
			if err == nil && (stream == nil || stream.Size() > s.size || (!s.allowSmaller && stream.Size() != s.size)) {
				err = errors.New("Live cold layer capacity differs from its top layer")
			}
			if err != nil && stream != nil {
				err = errors.Join(err, stream.Close())
				stream = nil
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.closed && stream != nil {
				err = errors.Join(io.ErrClosedPipe, stream.Close())
				stream = nil
			}
			s.stream, s.err = stream, err
		}()
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.ready:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, io.ErrClosedPipe
	}
	return s.stream, s.err
}
func (s *deferredLiveDisk) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	stream, err := s.open(ctx)
	if err != nil {
		return 0, err
	}
	if off > s.size || uint64(len(b)) > s.size-off {
		return 0, io.EOF
	}
	if off >= stream.Size() {
		clear(b)
		return len(b), nil
	}
	want := min(uint64(len(b)), stream.Size()-off)
	n, err := stream.ReadAt(ctx, b[:want], off)
	if err == nil && uint64(n) == want {
		clear(b[n:])
		return len(b), nil
	}
	return n, err
}
func (s *deferredLiveDisk) RunAt(off, limit uint64) (sparse.Run, error) {
	stream, err := s.open(s.ctx)
	if err != nil {
		return nil, err
	}
	if off >= s.size {
		return nil, io.EOF
	}
	if limit == 0 {
		return nil, errors.New("zero Live layer run limit")
	}
	if off >= stream.Size() {
		return liveDeferredHole{off, off + min(limit, s.size-off)}, nil
	}
	return stream.RunAt(off, min(limit, stream.Size()-off))
}

type liveDeferredHole struct{ start, end uint64 }

func (r liveDeferredHole) Offset() uint64       { return r.start }
func (r liveDeferredHole) End() uint64          { return r.end }
func (r liveDeferredHole) Kind() sparse.RunKind { return sparse.Hole }
func (r liveDeferredHole) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if off > r.end-r.start || uint64(len(b)) > r.end-r.start-off {
		return 0, io.EOF
	}
	clear(b)
	return len(b), nil
}
func (s *deferredLiveDisk) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.cancel()
	if s.stream != nil {
		return s.stream.Close()
	}
	return nil
}
