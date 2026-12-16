package artifact

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
)

const checkpointWindowSize = diffstore.MaxPresencePages * diffstore.PageSize

// checkpointExportView scopes sparse.Source lookups to a single export.
// A pin may be reused by later operations. Live readers also outlive the
// publication call, so neither should retain this context.
type checkpointExportView struct {
	*diffstore.View
	ctx context.Context
}

func (v checkpointExportView) RunAt(off, limit uint64) (sparse.Run, error) {
	return v.View.RunAtContext(v.ctx, off, limit)
}

func checkpointLayout(ctx context.Context, source sparse.Source, off, limit uint64) (sparse.Run, error) {
	if src, ok := source.(interface {
		RunAtContext(context.Context, uint64, uint64) (sparse.Run, error)
	}); ok {
		return src.RunAtContext(ctx, off, limit)
	}
	return source.RunAt(off, limit)
}

// checkpointStream borrows a pinned, concurrent random-access DIFF view.
// Only Data reads start work, so metadata walks never read payload.
// The owner must close the stream before releasing the underlying pin.
type checkpointStream struct {
	sparse.Source
	mu            sync.Mutex
	closed        bool
	current, next checkpointWindow
}

type checkpointWindow struct {
	offset uint64
	buf    []byte
	n      int
	err    error
	ready  chan struct{}
	cancel context.CancelFunc
}

type checkpointRun struct {
	sparse.Run
	stream *checkpointStream
}

func (s *checkpointStream) RunAt(off, limit uint64) (sparse.Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, os.ErrClosed
	}
	run, err := s.Source.RunAt(off, limit)
	if err != nil || run.Kind() != sparse.Data {
		return run, err
	}
	return checkpointRun{run, s}, nil
}

func (s *checkpointStream) ReadAt(ctx context.Context, dst []byte, off uint64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, os.ErrClosed
	}
	return s.Source.ReadAt(ctx, dst, off)
}

func (s *checkpointStream) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if s.next.ready != nil {
		s.next.cancel()
		<-s.next.ready
	}
	clear(s.current.buf)
	clear(s.next.buf)
	s.current, s.next = checkpointWindow{}, checkpointWindow{}
}

func (r checkpointRun) ReadAt(ctx context.Context, dst []byte, inner uint64) (int, error) {
	s := r.stream
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, os.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if inner > r.End()-r.Offset() || uint64(len(dst)) > r.End()-r.Offset()-inner || len(dst) == 0 {
		return r.Run.ReadAt(ctx, dst, inner)
	}
	off := r.Offset() + inner
	if w := &s.current; off >= w.offset && off+uint64(len(dst)) <= w.offset+uint64(w.n) {
		return copy(dst, w.buf[off-w.offset:]), nil
	}
	if w := &s.next; w.ready != nil {
		if w.offset != off {
			w.cancel()
		}
		select {
		case <-w.ready:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
		w.ready, w.cancel = nil, nil
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if w.offset == off {
			if w.err != nil {
				return 0, w.err
			}
			if w.n >= len(dst) {
				s.current, s.next = s.next, s.current
				s.prefetch(ctx, off+uint64(s.current.n))
				return copy(dst, s.current.buf[:s.current.n]), nil
			}
		}
	}
	n, err := r.Run.ReadAt(ctx, dst, inner)
	if err == nil && n == len(dst) && n >= 64<<10 {
		s.prefetch(ctx, off+uint64(n))
	}
	return n, err
}

func (s *checkpointStream) prefetch(ctx context.Context, off uint64) {
	if off >= s.Size() {
		return
	}
	w := &s.next
	// Reuse the two slots even across discontinuities. A Hole or Zero
	// must not allocate a data window, or evict one we already have.
	w.offset, w.n, w.err, w.ready = off, 0, nil, make(chan struct{})
	ctx, cancel := context.WithCancel(ctx)
	w.cancel = cancel
	go func() {
		defer close(w.ready)
		defer cancel()
		if ctx.Err() != nil {
			return
		}
		run, err := checkpointLayout(ctx, s.Source, off, checkpointWindowSize)
		if err != nil {
			// Like a canceled payload read, a canceled speculative lookup
			// is a cache miss for the next caller.
			if cause := ctx.Err(); cause != nil && errors.Is(err, cause) {
				return
			}
			w.err = err
			return
		}
		if run.Kind() != sparse.Data {
			return
		}
		if run.Offset() != off || run.End() <= off || run.End()-off > checkpointWindowSize {
			w.err = io.ErrUnexpectedEOF
			return
		}
		if w.buf == nil {
			w.buf = make([]byte, checkpointWindowSize)
		}
		length := int(run.End() - off)
		w.n, w.err = run.ReadAt(ctx, w.buf[:length], 0)
		// Cancellation belongs to the caller that started the prefetch.
		// Leave a cache miss so the next caller can use its own context.
		if cause := ctx.Err(); cause != nil && errors.Is(w.err, cause) {
			w.n, w.err = 0, nil
			return
		}
		if w.err == nil && w.n != length {
			w.err = io.ErrUnexpectedEOF
		}
	}()
}
