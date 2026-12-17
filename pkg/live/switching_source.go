package live

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sort"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
)

// SwitchingSource preserves one verified logical layout across backend changes.
// A Run captures only its interval; every ReadAt borrows the currently active
// backend. Switching never waits for earlier I/O or a RELEASE acknowledgement.
type SwitchingSource struct {
	metadata     Metadata
	layout       []layoutRun
	presence     []byte // Frozen disk coverage, independent of the current reader.
	mu           sync.Mutex
	active       *sourceBackend
	refs         int
	closed       bool
	ownerOnce    sync.Once
	closedSignal chan struct{}
	retired      sync.WaitGroup
	retireDone   []<-chan struct{}
}

type sourceBackend struct {
	stream   fetch.Stream
	ranges   *layoutCache // Incremental layout used by this backend only.
	users    int
	retired  bool
	local    bool
	complete bool
	drained  chan struct{}
}

func NewSwitchingSource(metadata Metadata, stream fetch.Stream) (*SwitchingSource, error) {
	if stream == nil || metadata.Validate() != nil || stream.Size() != metadata.Size {
		return nil, errors.New("live: invalid switching source")
	}
	return newSwitchingSource(metadata, stream)
}

// NewSwitchingStream shares the same backend lifetime and immutable layout
// machinery with local content providers that do not have a Live reference.
// Their caller validates the content identity before constructing this stream.
func NewSwitchingStream(size, payload uint64, stream fetch.Stream) (*SwitchingSource, error) {
	if stream == nil || payload > size || stream.Size() != size {
		return nil, errors.New("live: invalid switching stream")
	}
	return newSwitchingSource(Metadata{Size: size, PayloadSize: payload}, stream)
}

func switchingBackend(metadata Metadata, stream fetch.Stream) *SwitchingSource {
	return &SwitchingSource{metadata: metadata, active: &sourceBackend{stream: stream, drained: make(chan struct{})}, refs: 1, closedSignal: make(chan struct{})}
}

// NewSwitchingDisk pins the immutable coverage of a local checkpoint disk.
// The caller verifies disk identity and coverage before each SwitchLocal.
// Data and explicit Zero are distinguished only when a run is requested.
func NewSwitchingDisk(stream fetch.Stream, presence []byte) (*SwitchingSource, error) {
	if stream == nil || len(presence) == 0 || stream.Size()%4096 != 0 || uint64(len(presence)) != (stream.Size()/4096+7)/8 {
		return nil, ErrProtocol
	}
	s := switchingBackend(Metadata{Size: stream.Size(), PayloadSize: stream.Size()}, stream)
	s.presence = bytes.Clone(presence)
	return s, nil
}

// PresenceBitmap returns a private copy. A nil bitmap means that this stream
// carries an ordinary verified run list instead of checkpoint disk coverage.
func (s *SwitchingSource) PresenceBitmap(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return bytes.Clone(s.presence), nil
}

func newSwitchingSource(metadata Metadata, stream fetch.Stream) (*SwitchingSource, error) {
	s := switchingBackend(metadata, stream)
	if remote, ok := stream.(interface {
		Metadata() Metadata
		verifiedLayout() []layoutRun
		verifiedRanges() *layoutCache
	}); ok {
		verified := remote.Metadata()
		if metadata.Ref != "" && metadata != verified || metadata.Size != verified.Size || metadata.PayloadSize != verified.PayloadSize {
			return nil, errors.New("live: switching source metadata changed")
		}
		// Eager layouts are immutable. A negotiated peer can still
		// deliver replies to its cache while this backend drains.
		s.layout = remote.verifiedLayout()
		s.active.ranges = remote.verifiedRanges()
	} else if carrier.DiskRole(metadata.Role) {
		s.active.ranges = &layoutCache{}
	} else {
		for off := uint64(0); off < stream.Size(); {
			run, err := stream.RunAt(off, stream.Size()-off)
			if err != nil {
				return nil, err
			}
			if run == nil || run.Offset() != off || run.End() <= off || run.End() > stream.Size() || run.Kind() > sparse.Data {
				return nil, ErrProtocol
			}
			s.layout = append(s.layout, layoutRun{start: off, end: run.End(), kind: run.Kind()})
			off = run.End()
		}
	}
	return s, nil
}

func (s *SwitchingSource) Metadata() Metadata { return s.metadata }
func (s *SwitchingSource) Size() uint64       { return s.metadata.Size }
func (s *SwitchingSource) PayloadCommitment() (uint64, [32]byte, bool) {
	return s.metadata.PayloadSize, [32]byte{}, false
}
func (*SwitchingSource) TarStreamDigest(string) ([32]byte, bool) { return [32]byte{}, false }

func (s *SwitchingSource) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	backend, err := s.acquireBackend()
	if err != nil {
		return 0, err
	}
	defer s.releaseBackend(backend)
	return backend.stream.ReadAt(ctx, b, off)
}

func (s *SwitchingSource) acquireBackend() (*sourceBackend, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, io.ErrClosedPipe
	}
	s.active.users++
	return s.active, nil
}

func (s *SwitchingSource) releaseBackend(backend *sourceBackend) {
	s.mu.Lock()
	backend.users--
	if backend.retired && backend.users == 0 {
		close(backend.drained)
	}
	s.mu.Unlock()
}

func (s *SwitchingSource) RunAt(off, limit uint64) (sparse.Run, error) {
	return s.RunAtContext(context.Background(), off, limit)
}

// RunAtContext allows a following disk to cancel a pending layout RPC.
func (s *SwitchingSource) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if off >= s.Size() {
		return nil, io.EOF
	}
	if limit == 0 {
		return nil, errors.New("live: zero run limit")
	}
	// Any nonempty eager source has at least one verified run. Both
	// presence disks and ranged disks borrow the current backend.
	if s.layout == nil {
		for {
			backend, err := s.acquireBackend()
			if err != nil {
				return nil, err
			}
			run, retry, err := s.backendRun(ctx, backend, off, min(limit, s.Size()-off))
			s.releaseBackend(backend)
			if !retry {
				return run, err
			}
		}
	}
	i := sort.Search(len(s.layout), func(i int) bool { return s.layout[i].end > off })
	if i == len(s.layout) {
		return nil, ErrProtocol
	}
	r := s.layout[i]
	return switchingRun{s, off, min(r.end, off+min(limit, s.Size()-off)), r.kind}, nil
}

// backendRun borrows a single backend for the lookup. Never hold the switch
// lock across I/O. If the backend retired, repeat against the current one.
func (s *SwitchingSource) backendRun(ctx context.Context, backend *sourceBackend, off, limit uint64) (sparse.Run, bool, error) {
	if backend.ranges != nil {
		// A follower may have exposed only part of a logical Zero when the
		// verified local carrier starts serving it as zero-filled Data. Preserve
		// every published boundary and consult local storage only for gaps.
		capture := !backend.local && readPriority(ctx) == 1
		run, hit, err := backend.ranges.find(off, off+limit, capture)
		// A borrowed backend can see a late transport reply even on a
		// cache hit. Serialize the result with the local snapshot, without
		// holding the switch lock while waiting for the cache.
		s.mu.Lock()
		current := backend == s.active
		s.mu.Unlock()
		if !current {
			return nil, true, nil
		}
		if err != nil {
			return nil, false, err
		}
		if hit {
			return switchingRun{s, off, run.end, run.kind}, false, nil
		}
		off, limit = run.start, run.end-run.start
	}
	run, err := carrier.RunAtContext(ctx, backend.stream, off, limit)
	if err != nil {
		return nil, false, err
	}
	if run == nil || run.Offset() != off || run.End() <= off || run.End() > off+limit || run.Kind() > sparse.Data {
		return nil, false, ErrProtocol
	}
	if backend.ranges != nil {
		// Publish atomically with respect to SwitchLocal. A late result cannot
		// override an interval already served by the new backend.
		s.mu.Lock()
		defer s.mu.Unlock()
		if backend != s.active {
			return nil, true, nil
		}
		if err := backend.ranges.add([]layoutRun{{start: off, end: run.End(), kind: run.Kind()}}); err != nil {
			return nil, false, err
		}
		// Re-read the merged logical run from its original offset. A
		// sector-sized cache edge alone is not a verified boundary.
		return nil, true, nil
	}
	return switchingRun{s, off, run.End(), run.Kind()}, false, nil
}

type switchingRun struct {
	source     *SwitchingSource
	start, end uint64
	kind       sparse.RunKind
}

func (r switchingRun) Offset() uint64       { return r.start }
func (r switchingRun) End() uint64          { return r.end }
func (r switchingRun) Kind() sparse.RunKind { return r.kind }
func (r switchingRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if off > r.end-r.start || uint64(len(b)) > r.end-r.start-off {
		return 0, errors.New("live: read outside stable run")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if r.kind != sparse.Data {
		clear(b)
		return len(b), nil
	}
	return r.source.ReadAt(ctx, b, r.start+off)
}

func (s *SwitchingSource) retireLocked(backend *sourceBackend, complete bool) {
	backend.retired, backend.complete = true, complete
	if backend.users == 0 {
		close(backend.drained)
	}
	s.retired.Add(1)
	finished := make(chan struct{})
	s.retireDone = append(s.retireDone, finished)
	go func() {
		defer s.retired.Done()
		defer close(finished)
		<-backend.drained
		if complete {
			if source, ok := backend.stream.(interface{ Completed() }); ok {
				source.Completed()
			}
		}
		_ = backend.stream.Close()
	}()
}

// SwitchLocal takes ownership of local only on success. The receiver verifies
// the role, logical identity and metadata before publishing its local binding.
func (s *SwitchingSource) SwitchLocal(local fetch.Stream) error {
	if local == nil || local.Size() != s.Size() {
		return errors.New("live: local source size changed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return io.ErrClosedPipe
	}
	old := s.active
	ranges := old.ranges
	if _, shared := old.stream.(interface{ verifiedRanges() *layoutCache }); shared && ranges != nil {
		// A pending GET_RUNS updates the transport cache before backendRun
		// can check retirement. It must not overwrite a local Data/Zero edge.
		var err error
		ranges, err = ranges.localSnapshot(s.Size())
		if err != nil {
			return err
		}
	}
	s.active = &sourceBackend{stream: local, local: true, ranges: ranges, drained: make(chan struct{})}
	s.retireLocked(old, true)
	return nil
}

type sourceBorrow struct {
	*SwitchingSource
	once sync.Once
}

func (b *sourceBorrow) AllReadInputs(check carrier.InputCheck) bool {
	return check(b.SwitchingSource)
}

func (b *sourceBorrow) Close() error {
	b.once.Do(func() { _ = b.SwitchingSource.release() })
	return nil
}

func (s *SwitchingSource) Borrow() (fetch.Stream, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, io.ErrClosedPipe
	}
	s.refs++
	return &sourceBorrow{SwitchingSource: s}, nil
}

// Close returns the owner's reference. Borrowed runtime, metadata and receiver
// readers retain theirs independently. Closing a borrow cannot retire others.
func (s *SwitchingSource) Close() error { s.ownerOnce.Do(func() { _ = s.release() }); return nil }
func (s *SwitchingSource) release() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.refs--
	if s.refs == 0 {
		s.closed = true
		s.retireLocked(s.active, false)
		close(s.closedSignal)
	}
	return nil
}

// WaitClosed is for final owner shutdown after all borrows have been returned.
// It is never on the local visibility or foreground read path.
func (s *SwitchingSource) WaitClosed() { <-s.closedSignal; s.retired.Wait() }

// WaitRemoteDrained is used only after the owner's one local switch. It does
// not block new reads and does not wait for local borrowers to close.
func (s *SwitchingSource) WaitRemoteDrained() {
	s.mu.Lock()
	done := append([]<-chan struct{}(nil), s.retireDone...)
	s.mu.Unlock()
	for _, ch := range done {
		<-ch
	}
}
