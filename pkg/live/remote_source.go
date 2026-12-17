package live

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

// RemoteSource preserves a fixed authenticated binding and verified layout
// across address reconnects or explicit replacement FD handoffs. It has no
// receiver ownership; the runtime and holder share one receiver above it.
type RemoteSource struct {
	group   *Group
	known   *Source
	mu      sync.Mutex
	current *Source
	closed  bool
}

func (g *Group) Demand(ctx context.Context, ref string) error {
	s, err := g.Session(ctx)
	if err != nil {
		return err
	}
	return s.Demand(ref)
}

func (g *Group) Open(ctx context.Context, ref string, background bool) (*RemoteSource, error) {
	for attempt := 0; attempt < 2; attempt++ {
		session, err := g.Session(ctx)
		if err != nil {
			return nil, err
		}
		source, err := session.Open(ctx, ref, background)
		if err == nil {
			return &RemoteSource{group: g, known: source, current: source}, nil
		}
		var artifactErr *ArtifactError
		if ctx.Err() != nil || errors.As(err, &artifactErr) || errors.Is(err, ErrProtocol) {
			return nil, err
		}
		state := session.conn.State()
		if !state.Closed && !state.Closing && session.ctx.Err() == nil {
			return nil, err
		}
		if attempt == 1 {
			return nil, err
		}
	}
	return nil, ErrNewConnection
}

func (s *RemoteSource) verifiedRanges() *layoutCache { return s.known.ranges }
func (s *RemoteSource) Metadata() Metadata           { return s.known.metadata }
func (s *RemoteSource) verifiedLayout() []layoutRun  { return s.known.layout }
func (s *RemoteSource) Size() uint64                 { return s.known.Size() }
func (s *RemoteSource) PayloadCommitment() (uint64, [32]byte, bool) {
	return s.known.PayloadCommitment()
}
func (*RemoteSource) TarStreamDigest(string) ([32]byte, bool) { return [32]byte{}, false }

func (s *RemoteSource) reopen(ctx context.Context, previous *Source) (*Source, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, io.ErrClosedPipe
	}
	if s.current != previous {
		current := s.current
		s.mu.Unlock()
		return current, nil
	}
	s.mu.Unlock()
	session, err := s.group.Session(ctx)
	if err != nil {
		return nil, err
	}
	if session == previous.session {
		return nil, ErrNewConnection
	}
	source, err := session.openKnown(ctx, s.known.ref, readPriority(ctx) == 1, s.known)
	if err != nil {
		return nil, err
	}
	if source.metadata != s.known.metadata {
		source.Close()
		return nil, ErrProtocol
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		source.Close()
		return nil, io.ErrClosedPipe
	}
	if s.current != previous {
		current := s.current
		s.mu.Unlock()
		source.Close() // Return this concurrent registration's extra borrow.
		return current, nil
	}
	s.current = source
	s.mu.Unlock()
	previous.Close()
	return source, nil
}

func (s *RemoteSource) withSource(ctx context.Context, fn func(*Source) error) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return io.ErrClosedPipe
	}
	source := s.current
	s.mu.Unlock()
	err := fn(source)
	var artifactError *ArtifactError
	if err == nil || errors.Is(err, io.EOF) || ctx.Err() != nil || errors.As(err, &artifactError) || errors.Is(err, ErrProtocol) {
		return err
	}
	state := source.session.conn.State()
	if !errors.Is(err, ErrNewConnection) && !state.Closed && !state.Closing && source.session.ctx.Err() == nil {
		return err
	}
	source, err = s.reopen(ctx, source)
	if err != nil {
		return err
	}
	return fn(source)
}

func (s *RemoteSource) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	var n int
	err := s.withSource(ctx, func(src *Source) error {
		var err error
		n, err = src.ReadAt(ctx, b, off)
		return err
	})
	return n, err
}

func (s *RemoteSource) RunAt(off, limit uint64) (sparse.Run, error) {
	return s.RunAtContext(context.Background(), off, limit)
}
func (s *RemoteSource) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	var run sparse.Run
	err := s.withSource(ctx, func(src *Source) error {
		var err error
		run, err = src.RunAtContext(ctx, off, limit)
		return err
	})
	if err != nil {
		return nil, err
	}
	return remoteRun{s, run}, nil
}

type remoteRun struct {
	source *RemoteSource
	sparse.Run
}

func (r remoteRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if off > r.End()-r.Offset() || uint64(len(b)) > r.End()-r.Offset()-off {
		return 0, errors.New("live: read outside remote run")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if r.Kind() != sparse.Data {
		clear(b)
		return len(b), nil
	}
	return r.source.ReadAt(ctx, b, r.Offset()+off)
}
func (s *RemoteSource) Completed() {
	s.mu.Lock()
	source := s.current
	s.mu.Unlock()
	source.Completed()
}
func (s *RemoteSource) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	source := s.current
	s.mu.Unlock()
	return source.Close()
}
