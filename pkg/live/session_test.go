package live

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

func testRef(t *testing.T, id string) string {
	t.Helper()
	r, err := manifest.NewLiveRef(manifest.LiveLocator{SandboxID: "sandbox", CheckpointID: "cp", ArtifactID: id})
	if err != nil {
		t.Fatal(err)
	}
	return r.String()
}

func testSession(t *testing.T, objects map[string]OpenArtifact, limit uint32) (context.Context, *Session) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	key := [32]byte{0x31, 0x72}
	server, err := NewServer(key, objects, limit)
	if err != nil {
		listener.Close()
		cancel()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			err = server.ServeConn(ctx, conn)
		}
		done <- err
	}()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		listener.Close()
		cancel()
		t.Fatal(err)
	}
	scope := server.Scope()
	client, err := NewSession(ctx, conn, key, &scope)
	if err != nil {
		listener.Close()
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		client.Close()
		listener.Close()
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(time.Second):
			t.Error("live server did not exit")
		}
	})
	return ctx, client
}

type testSparse struct {
	size        uint64
	unit        uint64
	layoutCalls atomic.Uint64
	reads       atomic.Int64
	active      atomic.Int64
	read        func(context.Context, []byte, uint64) (int, error)
}

func (s *testSparse) Size() uint64 { return s.size }
func (s *testSparse) RunAt(offset, limit uint64) (sparse.Run, error) {
	s.layoutCalls.Add(1)
	if offset >= s.size {
		return nil, io.EOF
	}
	if limit == 0 {
		return nil, errors.New("zero limit")
	}
	end := offset + min(limit, s.size-offset)
	kind := sparse.Data
	if s.unit != 0 {
		end = min(end, (offset/s.unit+1)*s.unit)
		kind = sparse.RunKind(offset / s.unit % 3)
	}
	return testRun{s, offset, end, kind}, nil
}
func (s *testSparse) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	s.reads.Add(1)
	s.active.Add(1)
	defer s.active.Add(-1)
	if s.read != nil {
		return s.read(ctx, b, off)
	}
	for i := range b {
		b[i] = byte(off + uint64(i))
	}
	return len(b), nil
}

type testRun struct {
	source      *testSparse
	offset, end uint64
	kind        sparse.RunKind
}

func (r testRun) Offset() uint64       { return r.offset }
func (r testRun) End() uint64          { return r.end }
func (r testRun) Kind() sparse.RunKind { return r.kind }
func (r testRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	return r.source.ReadAt(ctx, b, r.offset+off)
}

func testObject(t *testing.T, ref, role string, source *testSparse, opened *atomic.Int64) OpenArtifact {
	t.Helper()
	return func(context.Context) (*Artifact, error) {
		if opened != nil {
			opened.Add(1)
		}
		pin := &testPinnedSource{source: source, t: t}
		return &Artifact{Metadata: Metadata{Ref: ref, Role: role, Entry: "image", Size: source.Size(), PayloadSize: source.Size()}, Source: pin, Close: pin.close}, nil
	}
}

// Each registration owns a distinct pin, including re-registrations of the same
// immutable backing source. A new registration may read while an older pin is
// being released; only reads through that older pin must have drained.
type testPinnedSource struct {
	source *testSparse
	t      *testing.T
	mu     sync.Mutex
	active int
	closed bool
}

func (p *testPinnedSource) Size() uint64 { return p.source.Size() }
func (p *testPinnedSource) enter() func() {
	p.mu.Lock()
	if p.closed {
		p.t.Error("read through a released source pin")
	}
	p.active++
	p.mu.Unlock()
	return func() { p.mu.Lock(); p.active--; p.mu.Unlock() }
}
func (p *testPinnedSource) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	leave := p.enter()
	defer leave()
	return p.source.ReadAt(ctx, b, off)
}
func (p *testPinnedSource) RunAt(off, limit uint64) (sparse.Run, error) {
	leave := p.enter()
	defer leave()
	run, err := p.source.RunAt(off, limit)
	if err != nil {
		return nil, err
	}
	return testPinnedRun{p, run}, nil
}
func (p *testPinnedSource) close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.active != 0 {
		p.t.Error("closed source pin before its own reads drained")
	}
	if p.closed {
		p.t.Error("closed source pin twice")
	}
	p.closed = true
	return nil
}

type testPinnedRun struct {
	pin *testPinnedSource
	sparse.Run
}

func (r testPinnedRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	leave := r.pin.enter()
	defer leave()
	return r.Run.ReadAt(ctx, b, off)
}

func TestFirstRegistrationWaiterCancellationDoesNotCancelOtherBorrower(t *testing.T) {
	ref := testRef(t, "overlay/cancel")
	entered, release := make(chan struct{}), make(chan struct{})
	var opens atomic.Int64
	ctx, session := testSession(t, map[string]OpenArtifact{ref: func(ctx context.Context) (*Artifact, error) {
		if opens.Add(1) == 1 {
			close(entered)
		}
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return testObject(t, ref, "overlay", &testSparse{size: 4096}, nil)(ctx)
	}}, 1)
	first, cancel := context.WithCancel(ctx)
	firstResult := make(chan error, 1)
	go func() {
		source, err := session.Open(first, ref, false)
		if source != nil {
			source.Close()
		}
		firstResult <- err
	}()
	<-entered
	secondResult := make(chan error, 1)
	go func() {
		source, err := session.Open(ctx, ref, false)
		if source != nil {
			var b [1]byte
			_, err = source.ReadAt(ctx, b[:], 7)
			source.Close()
		}
		secondResult <- err
	}()
	for {
		session.mu.Lock()
		joined := session.sources[ref].borrowers == 2
		changed := session.changed
		session.mu.Unlock()
		if joined {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	cancel()
	if err := <-firstResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled waiter: %v", err)
	}
	close(release)
	if err := <-secondResult; err != nil {
		t.Fatalf("surviving borrower: %v", err)
	}
	if opens.Load() != 1 {
		t.Fatalf("cancellation restarted shared registration: %d", opens.Load())
	}
}

type registrationWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *registrationWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestCancelledRegistrationDoesNotAbsorbNewOpen(t *testing.T) {
	for _, limit := range []uint32{1, 2} {
		for _, background := range []bool{false, true} {
			t.Run(fmt.Sprintf("streams=%d/background=%t", limit, background), func(t *testing.T) {
				ref := testRef(t, "overlay/cancelled-registration")
				entered := make(chan struct{})
				var opens atomic.Int64
				ctx, session := testSession(t, map[string]OpenArtifact{ref: func(ctx context.Context) (*Artifact, error) {
					if opens.Add(1) == 1 {
						close(entered)
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return testObject(t, ref, "overlay", &testSparse{size: 4096}, nil)(ctx)
				}}, limit)
				first, cancel := context.WithCancel(ctx)
				defer cancel()
				firstDone := make(chan error, 1)
				go func() {
					source, err := session.Open(first, ref, background)
					if source != nil {
						source.Close()
					}
					firstDone <- err
				}()
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				session.mu.Lock()
				old := session.sources[ref].reg
				session.mu.Unlock()
				// Hold terminal cleanup so the retry reaches acquire while the
				// cancelled registration still owns its transport slot.
				old.mu.Lock()
				drain := sync.OnceFunc(old.mu.Unlock)
				defer drain()
				cancel()
				if err := <-firstDone; !errors.Is(err, context.Canceled) {
					t.Fatalf("cancelled opener: %v", err)
				}
				second := &registrationWaitContext{Context: ctx, waiting: make(chan struct{})}
				secondDone := make(chan error, 1)
				go func() {
					source, err := session.Open(second, ref, false)
					if source != nil {
						var b [1]byte
						_, err = source.ReadAt(ctx, b[:], 7)
						if err == nil && b[0] != 7 {
							err = fmt.Errorf("retry read returned %d", b[0])
						}
						source.Close()
					}
					secondDone <- err
				}()
				select {
				case <-second.waiting:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				session.mu.Lock()
				retained := session.streams[old]
				session.mu.Unlock()
				if !retained {
					t.Fatal("cancelled registration lost its transport ownership before cleanup")
				}
				drain()
				if err := <-secondDone; err != nil {
					t.Fatalf("new opener with a live context failed: %v", err)
				}
				if opens.Load() != 2 {
					t.Fatalf("retry did not open an independent registration: %d", opens.Load())
				}
			})
		}
	}
}

func TestOneStreamSnapshotSandboxSnapshotWithCachedLayout(t *testing.T) {
	sRef, eRef := testRef(t, "S/g1/v1"), testRef(t, "E/g1/v1")
	source := &testSparse{size: 2050, unit: 1}
	other := &testSparse{size: 8192}
	var opens atomic.Int64
	ctx, session := testSession(t, map[string]OpenArtifact{sRef: testObject(t, sRef, "S", source, &opens), eRef: testObject(t, eRef, "E", other, nil)}, 1)
	s, err := session.Open(ctx, sRef, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if len(s.layout) != 2050 || source.layoutCalls.Load() != 2050 {
		t.Fatalf("layout len=%d calls=%d", len(s.layout), source.layoutCalls.Load())
	}
	var got [1]byte
	if _, err = s.ReadAt(ctx, got[:], 2); err != nil || got[0] != 2 {
		t.Fatalf("first S %x %v", got, err)
	}
	e, err := session.Open(ctx, eRef, false)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if _, err = e.ReadAt(ctx, got[:], 71); err != nil || got[0] != 71 {
		t.Fatalf("E %x %v", got, err)
	}
	if _, err = s.ReadAt(ctx, got[:], 5); err != nil || got[0] != 5 {
		t.Fatalf("second S %x %v", got, err)
	}
	if opens.Load() != 2 || source.layoutCalls.Load() != 2052 {
		t.Fatalf("S was not re-registered with its cached layout: opens=%d layout calls=%d", opens.Load(), source.layoutCalls.Load())
	}
	if session.conn.State().StreamsActive > 1 {
		t.Fatal("exceeded peer stream limit")
	}
}

func TestConcurrentReadsCancellationAndExactRangeSharing(t *testing.T) {
	ref := testRef(t, "memory/g1")
	entered, release := make(chan struct{}, 1), make(chan struct{})
	source := &testSparse{size: 1 << 20}
	source.read = func(ctx context.Context, b []byte, off uint64) (int, error) {
		if off == 0 {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		for i := range b {
			b[i] = byte(off + uint64(i))
		}
		return len(b), nil
	}
	ctx, session := testSession(t, map[string]OpenArtifact{ref: testObject(t, ref, "memory", source, nil)}, 4)
	s, err := session.Open(ctx, ref, true)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	first, cancel := context.WithCancel(Background(ctx))
	firstDone := make(chan error, 1)
	secondDone := make(chan error, 1)
	go func() { var b [32]byte; _, err := s.ReadAt(first, b[:], 0); firstDone <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	go func() {
		var b [32]byte
		_, err := s.ReadAt(ctx, b[:], 0)
		if err == nil && !bytes.Equal(b[:], sequence(0, 32)) {
			err = errors.New("shared data differs")
		}
		secondDone <- err
	}()
	for {
		session.mu.Lock()
		call := session.calls[readKey{source: s, length: 32}]
		joined := call != nil && call.waiters == 2
		changed := session.changed
		session.mu.Unlock()
		if joined {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	cancel()
	if err := <-firstDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("first caller %v", err)
	}
	var fast [32]byte
	if _, err = s.ReadAt(ctx, fast[:], 97); err != nil || !bytes.Equal(fast[:], sequence(97, 32)) {
		t.Fatalf("later read blocked or mismatched: %x %v", fast, err)
	}
	if source.reads.Load() != 2 {
		t.Fatalf("same range transferred twice: %d", source.reads.Load())
	}
	close(release)
	if err := <-secondDone; err != nil {
		t.Fatal(err)
	}
}

func sequence(offset, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(offset + i)
	}
	return b
}

func TestCanceledReadDoesNotAbsorbNewWaitersWhileDraining(t *testing.T) {
	ref := testRef(t, "memory/cancelled-read")
	entered, cancelled := make(chan struct{}), make(chan struct{})
	firstGate, secondGate := make(chan struct{}), make(chan struct{})
	releaseFirst := sync.OnceFunc(func() { close(firstGate) })
	releaseSecond := sync.OnceFunc(func() { close(secondGate) })
	defer releaseFirst()
	defer releaseSecond()
	source := &testSparse{size: 4096}
	source.read = func(ctx context.Context, b []byte, off uint64) (int, error) {
		if source.reads.Load() == 1 {
			close(entered)
			<-ctx.Done()
			close(cancelled)
			<-firstGate // A cancelled backing read may still need to drain.
			return 0, ctx.Err()
		}
		<-secondGate
		copy(b, sequence(int(off), len(b)))
		return len(b), nil
	}
	ctx, session := testSession(t, map[string]OpenArtifact{ref: testObject(t, ref, "memory", source, nil)}, 2)
	s, err := session.Open(ctx, ref, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	first, cancel := context.WithCancel(ctx)
	defer cancel()
	firstDone := make(chan error, 1)
	go func() { var b [32]byte; _, err := s.ReadAt(first, b[:], 0); firstDone <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	key := readKey{source: s, length: 32}
	session.mu.Lock()
	old := session.calls[key]
	session.mu.Unlock()
	cancel()
	if err := <-firstDone; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	select {
	case <-cancelled:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	session.mu.Lock()
	wire := session.demandWire
	session.mu.Unlock()
	if wire != 1 {
		t.Fatal("cancelled read released its wire slot before draining", wire)
	}
	secondDone := make(chan error, 1)
	go func() {
		var b [32]byte
		_, err := s.ReadAt(ctx, b[:], 0)
		if err == nil && !bytes.Equal(b[:], sequence(0, 32)) {
			err = errors.New("new read returned incorrect bytes")
		}
		secondDone <- err
	}()
	for {
		session.mu.Lock()
		call := session.calls[key]
		waiting := call != nil && call.waiters > 0
		changed := session.changed
		session.mu.Unlock()
		if waiting {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	releaseFirst()
	select {
	case <-old.done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	session.mu.Lock()
	current := session.calls[key]
	session.mu.Unlock()
	if current == nil || current == old {
		t.Fatal("draining the cancelled call lost the new read")
	}
	releaseSecond()
	if err := <-secondDone; err != nil {
		t.Fatalf("new caller with a live context failed: %v", err)
	}
	if source.reads.Load() != 2 {
		t.Fatal("new caller did not get an independent wire read")
	}
}

func TestSparseReadsKeepHoleAndZeroDistinctAndRejectWireRange(t *testing.T) {
	ref := testRef(t, "overlay/g1")
	source := &testSparse{size: 9 * 4096, unit: 4096}
	ctx, session := testSession(t, map[string]OpenArtifact{ref: testObject(t, ref, "overlay", source, nil)}, 2)
	s, err := session.Open(ctx, ref, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i, kind := range []sparse.RunKind{sparse.Hole, sparse.Zero, sparse.Data} {
		r, err := s.RunAt(uint64(i*4096), 4096)
		if err != nil || r.Kind() != kind {
			t.Fatalf("run %d: %v %v", i, r, err)
		}
	}
	b := bytes.Repeat([]byte{0xff}, 3*4096)
	if _, err = s.ReadAt(ctx, b, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b[:8192], make([]byte, 8192)) || !bytes.Equal(b[8192:], sequence(8192, 4096)) {
		t.Fatal("sparse bytes differ")
	}
	if source.reads.Load() != 1 {
		t.Fatalf("read hole/zero payload %d", source.reads.Load())
	}
	r, err := session.acquire(ctx, s, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, request := range []readRequest{{offset: 0, length: 1}, {offset: 8191, length: 2}, {offset: ^uint64(0), length: 2}, {offset: 8192, length: MaxRead + 1}} {
		_, err := r.request(ctx, request, dataOnly, nil)
		var e *ArtifactError
		if !errors.As(err, &e) || e.Code != "RANGE" {
			t.Fatalf("range %+v: %v", request, err)
		}
	}
	session.unborrow(r)
	if _, err = session.Open(ctx, testRef(t, "E/not-authorized"), false); err == nil {
		t.Fatal("opened unauthorized artifact")
	}
	if _, err = s.ReadAt(ctx, b[:32], 8192); err != nil {
		t.Fatalf("stream refusal killed another artifact: %v", err)
	}
}

func TestManyConcurrentReadsMatchIDs(t *testing.T) {
	ref := testRef(t, "image/g1")
	source := &testSparse{size: 1 << 20}
	ctx, session := testSession(t, map[string]OpenArtifact{ref: testObject(t, ref, "image", source, nil)}, 4)
	s, err := session.Open(ctx, ref, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b := make([]byte, 113)
			off := i * 971
			if _, err := s.ReadAt(ctx, b, uint64(off)); err != nil || !bytes.Equal(b, sequence(off, len(b))) {
				t.Error(fmt.Sprintf("read %d: %v", off, err))
			}
		}()
	}
	wg.Wait()
}
