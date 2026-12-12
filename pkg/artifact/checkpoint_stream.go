package artifact

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
)

const checkpointWindowSize = diffstore.MaxPresencePages * diffstore.PageSize

// checkpointStream overlaps the next DIFF read with the consumer's hashing
// and encoding. Only data reads start work: the tarstream metadata walk must
// never read the payload. The publisher owns the pin until close returns.
type checkpointStream struct {
	sparse.Source
	mu            sync.Mutex
	current, next *checkpointWindow
}

type checkpointWindow struct {
	offset uint64
	buf    []byte
	n      int
	err    error
	ready  chan struct{}
}

type checkpointRun struct {
	sparse.Run
	stream *checkpointStream
}

func (s *checkpointStream) RunAt(off, limit uint64) (sparse.Run, error) {
	run, err := s.Source.RunAt(off, limit)
	if err != nil || run.Kind() != sparse.Data {
		return run, err
	}
	return checkpointRun{run, s}, nil
}

func (s *checkpointStream) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.next != nil {
		<-s.next.ready
		clear(s.next.buf)
		s.next = nil
	}
	if s.current != nil {
		clear(s.current.buf)
		s.current = nil
	}
}

func (r checkpointRun) ReadAt(ctx context.Context, dst []byte, inner uint64) (int, error) {
	if inner > r.End()-r.Offset() || uint64(len(dst)) > r.End()-r.Offset()-inner || len(dst) == 0 {
		return r.Run.ReadAt(ctx, dst, inner)
	}
	s := r.stream
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	off := r.Offset() + inner
	if w := s.current; w != nil && off >= w.offset && off+uint64(len(dst)) <= w.offset+uint64(w.n) {
		return copy(dst, w.buf[off-w.offset:]), nil
	}
	var spare *checkpointWindow
	if s.next != nil {
		w := s.next
		<-w.ready
		s.next = nil
		spare = w
		if err := ctx.Err(); err != nil {
			clear(w.buf)
			return 0, err
		}
		if w.offset == off && w.err == nil && w.n >= len(dst) {
			old := s.current
			s.current = w
			if old != nil {
				clear(old.buf)
			}
			s.prefetch(ctx, off+uint64(w.n), old)
			return copy(dst, w.buf[:w.n]), nil
		}
		clear(w.buf)
		if w.offset == off && w.err != nil {
			return 0, w.err
		}
	}
	n, err := r.Run.ReadAt(ctx, dst, inner)
	if err == nil && n == len(dst) && n >= 64<<10 {
		s.prefetch(ctx, off+uint64(n), spare)
	}
	return n, err
}

func (s *checkpointStream) prefetch(ctx context.Context, off uint64, w *checkpointWindow) {
	if off >= s.Size() {
		return
	}
	if w == nil {
		w = &checkpointWindow{buf: make([]byte, checkpointWindowSize)}
	}
	w.offset, w.n, w.err, w.ready = off, 0, nil, make(chan struct{})
	s.next = w
	go func() {
		defer close(w.ready)
		run, err := s.Source.RunAt(off, checkpointWindowSize)
		if err != nil {
			w.err = err
			return
		}
		if run.Kind() != sparse.Data {
			return
		}
		length := int(run.End() - off)
		w.n, w.err = run.ReadAt(ctx, w.buf[:length], 0)
		// A canceled speculative read is a cache miss for the next caller.
		// Keep unrelated I/O errors and let ReadAt check its own context.
		if cause := ctx.Err(); cause != nil && errors.Is(w.err, cause) {
			w.n, w.err = 0, nil
			return
		}
		if w.err == nil && w.n != length {
			w.err = io.ErrUnexpectedEOF
		}
	}()
}
