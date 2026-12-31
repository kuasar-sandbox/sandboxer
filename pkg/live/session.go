package live

import (
	"context"
	"errors"
	"net"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/livepriority"
	"golang.org/x/net/http2"
)

var ErrNewConnection = errors.New("live: a new authenticated connection is required")

// Session owns one authenticated connection. It remains alive while its graph
// owner enumerates dependencies, even when it temporarily has no open streams.
type Session struct {
	ctx             context.Context
	cancel          context.CancelFunc
	conn            *http2.ClientConn
	scope           [32]byte
	mu              sync.Mutex
	changed         chan struct{}
	sources         map[string]*Source
	streams         map[*registration]bool
	closed          bool
	calls           map[readKey]*readCall
	demandReaders   int
	demandRefs      map[string]bool
	demandWire      int
	backgroundBytes uint64
}

// NewSession takes ownership of conn on both success and failure. It starts H2
// immediately after mutual authentication, without an extra SETTINGS/PING RTT.
func NewSession(ctx context.Context, conn net.Conn, key [32]byte, expected *[32]byte) (*Session, error) {
	stopOpening := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopOpening()
	tunnel, scope, err := AuthenticateClient(ctx, conn, key, expected)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	transport := &http2.Transport{AllowHTTP: true, DisableCompression: true, MaxHeaderListSize: MaxJSON, StrictMaxConcurrentStreams: true}
	observed := &sessionConn{Conn: tunnel}
	client, err := transport.NewClientConn(observed)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	life, cancel := context.WithCancel(ctx)
	s := &Session{ctx: life, cancel: cancel, conn: client, scope: scope, changed: make(chan struct{}), sources: map[string]*Source{}, streams: map[*registration]bool{}, calls: map[readKey]*readCall{}}
	observed.session.Store(s)
	context.AfterFunc(life, func() { _ = client.Close(); s.mu.Lock(); s.closed = true; s.signal(); s.mu.Unlock() })
	return s, nil
}

// The HTTP/2 reader processes the preceding frames before requesting more bytes.
// Wake admission when SETTINGS changes, even if the first artifact is still
// waiting for response headers. This adds neither a PING nor a polling delay.
type sessionConn struct {
	net.Conn
	session    atomic.Pointer[Session]
	maxStreams uint32 // connection reader only
}

func (c *sessionConn) Read(b []byte) (int, error) {
	if s := c.session.Load(); s != nil {
		limit := s.conn.State().MaxConcurrentStreams
		if limit != c.maxStreams {
			c.maxStreams = limit
			s.mu.Lock()
			s.signal()
			s.mu.Unlock()
		}
	}
	return c.Conn.Read(b)
}

func (s *Session) Scope() [32]byte { return s.scope }
func (s *Session) Close() error    { s.cancel(); return s.conn.Close() }
func (s *Session) signal()         { close(s.changed); s.changed = make(chan struct{}) }

// Open returns a logical Source, independent of its current H2 registration.
// Multiple opens of a ref share the same verified metadata, layout and reads.
func (s *Session) Open(ctx context.Context, ref string, background bool) (*Source, error) {
	return s.openKnown(ctx, ref, background, nil)
}

// Demand promotes metadata without acquiring or releasing a source borrower.
// Remembering demand also covers a foreground OPEN before background Prepare.
func (s *Session) Demand(ref string) error {
	if err := serviceRef(ref); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrNewConnection
	}
	if s.demandRefs == nil {
		s.demandRefs = map[string]bool{}
	}
	s.demandRefs[ref] = true
	if source := s.sources[ref]; source != nil && source.reg != nil && !source.reg.closing {
		source.reg.promote()
	}
	s.signal()
	return nil
}

func (s *Session) openKnown(ctx context.Context, ref string, background bool, known *Source) (*Source, error) {
	if err := serviceRef(ref); err != nil {
		return nil, err
	}
	s.mu.Lock()
	background = background && !s.demandRefs[ref]
	source := s.sources[ref]
	if source == nil {
		source = &Source{session: s, ref: ref}
		if known != nil && known.verified && known.ref == ref {
			source.metadata, source.layout, source.verified = known.metadata, known.layout, true
			source.ranges = known.ranges
		}
		s.sources[ref] = source
	}
	source.borrowers++
	if !background {
		s.demandReaders++
		s.signal()
	}
	s.mu.Unlock()
	if !background {
		defer func() { s.mu.Lock(); s.demandReaders--; s.signal(); s.mu.Unlock() }()
	}
	priority := uint8(0)
	if background {
		priority = 1
	}
	reg, err := s.acquire(ctx, source, priority, nil)
	if err != nil {
		_ = source.Close()
		return nil, err
	}
	s.unborrow(reg)
	return source, nil
}

// acquire borrows a registration for an operation. New registrations may yield
// an idle S stream even while its logical Source stays open, permitting E to
// open on peers whose maximum concurrent stream setting is one.
func (s *Session) acquire(ctx context.Context, source *Source, priority uint8, promote <-chan struct{}) (*registration, error) {
	refusedRetry := false
	// Reconnecting a follower may have to repeat OPEN before its READ or
	// GET_RUNS exists. The downstream request can still be promoted then.
	metadata := priority != 0 && promote == nil
	if metadata {
		promote = livepriority.Demand(ctx)
	}
	// A busy registration remains usable until it drains. A competitor
	// withdraws its own request when canceled, promoted or admitted.
	var waiting *registration
	var level uint8
	withdraw := func() { // s.mu held
		if waiting != nil {
			waiting.contenders[level]--
			waiting = nil
			s.signal()
		}
	}
	defer func() {
		if waiting != nil {
			s.mu.Lock()
			withdraw()
			s.mu.Unlock()
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		if s.closed || s.ctx.Err() != nil {
			s.mu.Unlock()
			return nil, ErrNewConnection
		}
		if source.fatal != nil {
			err := source.fatal
			s.mu.Unlock()
			return nil, err
		}
		// A foreground waiter can join before we have a stream or a
		// request ID. Recheck under the same lock used by markDemand.
		if metadata && s.demandRefs[source.ref] {
			priority, promote = 0, nil
		}
		select {
		case <-promote:
			priority, promote = 0, nil
		default:
		}
		if waiting != nil && (waiting.closing || !s.streams[waiting] || priority != level || source.reg != nil) {
			withdraw()
		}
		if r := source.reg; r != nil && !r.closing && priority == 0 {
			r.promote()
		}
		// Give an actual waiter a chance to acquire a slot under sustained
		// traffic, but never stall demand for a background OPEN.
		if r := source.reg; r != nil && !r.closing && !r.opening && !r.yield &&
			r.contenders[0] == 0 && (priority == 0 || r.contenders[1] == 0) {
			r.busy++
			s.mu.Unlock()
			return r, nil
		}
		state := s.conn.State()
		if state.Closing || state.Closed {
			s.mu.Unlock()
			return nil, ErrNewConnection
		}
		limit := int(state.MaxConcurrentStreams)
		if limit == 0 {
			limit = 1
		}
		if priority == 1 && limit > 1 {
			limit--
		}
		// On Go 1.27 x/net estimates the peer limit using two separate
		// snapshots. An extra OPEN queued inside the transport can wait
		// forever for the registration it should have asked to yield.
		// Let the first OPEN proceed while a previous stream drains.
		if source.reg == nil && len(s.streams) < limit && (len(s.streams) == 0 || s.conn.CanTakeNewRequest()) {
			withdraw()
			r := newRegistration(s, source, priority)
			r.opening = true
			s.streams[r] = true
			source.reg = r
			go s.openRegistration(r)
		}
		if r := source.reg; r != nil && !r.closing && r.opening {
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-promote:
				priority, promote = 0, nil
				continue
			case <-r.opened:
			}
			s.mu.Lock()
			err := r.openErr
			s.mu.Unlock()
			if err != nil {
				// A cancelled stream can still occupy the peer's concurrency slot
				// while its reset drains. REFUSED_STREAM guarantees this new OPEN
				// was not processed. Retry it once on the same authenticated
				// connection with a fresh registration; never replay other errors.
				var streamErr http2.StreamError
				if !refusedRetry && errors.As(err, &streamErr) && streamErr.Code == http2.ErrCodeRefusedStream {
					refusedRetry = true
					continue
				}
				return nil, err
			}
			continue
		}
		var candidate *registration
		if source.reg == nil {
			for r := range s.streams {
				if r.closing || r.opening || waiting != nil && r.busy != 0 {
					continue
				}
				if candidate == nil || r.busy == 0 && candidate.busy != 0 || r.priority == 1 && candidate.priority == 0 && r.busy == candidate.busy {
					candidate = r
				}
			}
			if candidate != nil {
				if candidate.busy == 0 {
					withdraw()
					candidate.closing = true
					go candidate.release(1)
				} else {
					waiting, level = candidate, priority
					waiting.contenders[level]++
				}
			}
		}
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.ctx.Done():
			return nil, ErrNewConnection
		case <-promote:
			priority, promote = 0, nil
		case <-changed:
		}
	}
}

// Registration belongs to all logical-source borrowers, not the first waiter.
// A cancelled metadata read cannot cancel a concurrent runtime open.
func (s *Session) openRegistration(r *registration) {
	err := r.open(r.ctx)
	if err != nil {
		r.fail(err)
	}
	s.mu.Lock()
	r.openErr, r.opening = err, false
	close(r.opened)
	s.signal()
	s.mu.Unlock()
}

func (s *Session) unborrow(r *registration) {
	s.mu.Lock()
	r.busy--
	if r.busy == 0 && !r.closing && (r.yield || r.contenders != [2]int{}) {
		r.closing = true
		reason := byte(1)
		if r.completed {
			reason = 0
		}
		go r.release(reason)
	}
	s.signal()
	s.mu.Unlock()
}

type readKey struct {
	source *Source
	offset uint64
	length uint32
	mode   requestMode
}

type readCall struct {
	key      readKey
	priority atomic.Uint32
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	waiters  int           // session.mu
	promote  chan struct{} // closed once when foreground joins a background operation
	data     []byte
	err      error
}

func (s *Session) read(ctx context.Context, source *Source, dst []byte, offset uint64, priority uint8) error {
	data, err := s.request(ctx, readKey{source: source, offset: offset, length: uint32(len(dst))}, priority)
	copy(dst, data)
	return err
}

func (s *Session) request(ctx context.Context, key readKey, priority uint8) ([]byte, error) {
	s.mu.Lock()
	call := s.calls[key]
	if call == nil {
		life, cancel := context.WithCancel(s.ctx)
		call = &readCall{key: key, ctx: life, cancel: cancel, done: make(chan struct{})}
		if priority == 1 {
			call.promote = make(chan struct{})
		}
		call.priority.Store(uint32(priority))
		s.calls[key] = call
		go s.perform(call)
	}
	markDemand := func() {
		priority = 0
		s.demandReaders++
		if call.priority.Swap(0) != 0 && call.promote != nil {
			close(call.promote)
		}
		s.signal()
	}
	var demand <-chan struct{}
	if priority == 0 {
		markDemand()
	} else {
		demand = livepriority.Demand(ctx)
	}
	call.waiters++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		call.waiters--
		if call.waiters == 0 {
			// Stop coalescing new readers with this cancelled operation. Its
			// registration and wire budget remain owned by perform until drain.
			if s.calls[key] == call {
				delete(s.calls, key)
			}
			call.cancel()
		}
		if priority == 0 {
			s.demandReaders--
			s.signal()
		}
		s.mu.Unlock()
	}()
	for {
		select {
		case <-demand:
			demand = nil
			s.mu.Lock()
			markDemand()
			s.mu.Unlock()
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-call.done:
			if call.err != nil {
				return nil, call.err
			}
			return call.data, nil
		}
	}
}

func (s *Session) reserve(call *readCall, remaining int) (int, func(), error) {
	for {
		if err := call.ctx.Err(); err != nil {
			return 0, nil, err
		}
		s.mu.Lock()
		background := call.priority.Load() != 0
		count := min(remaining, MaxRead)
		limit := uint64(4 << 20)
		if s.demandReaders > 0 {
			limit = MaxRead
			if background {
				count = min(count, 64<<10)
			}
		}
		if !background || s.backgroundBytes+uint64(count) <= limit {
			if background {
				s.backgroundBytes += uint64(count)
			} else {
				s.demandWire++
			}
			s.mu.Unlock()
			return count, func() {
				s.mu.Lock()
				if background {
					s.backgroundBytes -= uint64(count)
				} else {
					s.demandWire--
				}
				s.signal()
				s.mu.Unlock()
			}, nil
		}
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-call.ctx.Done():
			return 0, nil, call.ctx.Err()
		case <-changed:
		}
	}
}

func (s *Session) perform(call *readCall) {
	defer func() {
		call.cancel()
		s.mu.Lock()
		if s.calls[call.key] == call {
			delete(s.calls, call.key)
		}
		close(call.done)
		s.signal()
		s.mu.Unlock()
	}()
	if call.key.mode != dataOnly {
		budget := layoutBudget
		if call.key.mode == runsOrData {
			budget = max(budget, int(call.key.length))
		}
		_, release, err := s.reserve(call, budget)
		if err != nil {
			call.err = err
			return
		}
		defer release()
		r, err := s.acquire(call.ctx, call.key.source, uint8(call.priority.Load()), call.promote)
		if err != nil {
			call.err = err
			return
		}
		defer s.unborrow(r)
		// A legacy registration may have supplied the entire layout on reopen.
		if r.ranged {
			call.data, call.err = r.request(call.ctx, readRequest{call.key.offset, call.key.length, uint8(call.priority.Load())}, call.key.mode, call.promote)
		}
		return
	}
	for offset := 0; offset < int(call.key.length); {
		count, release, err := s.reserve(call, int(call.key.length)-offset)
		if err != nil {
			call.err = err
			return
		}
		if call.data == nil {
			call.data = make([]byte, call.key.length)
		}
		r, err := s.acquire(call.ctx, call.key.source, uint8(call.priority.Load()), call.promote)
		if err != nil {
			release()
			call.err = err
			return
		}
		priority := uint8(call.priority.Load())
		// A foreground request may have arrived while this registration waited.
		count = min(count, s.chunkSize(priority))
		start := call.key.offset + uint64(offset)
		if len(r.legacy) > 0 {
			i := sort.Search(len(r.legacy), func(i int) bool { return r.legacy[i].end > start })
			if i == len(r.legacy) || r.legacy[i].start > start || r.legacy[i].kind != sparse.Data {
				s.unborrow(r)
				release()
				call.err = ErrProtocol
				return
			}
			count = int(min(uint64(count), r.legacy[i].end-start))
		}
		data, err := r.request(call.ctx, readRequest{offset: start, length: uint32(count), priority: priority}, dataOnly, call.promote)
		s.unborrow(r)
		release()
		if err != nil {
			call.err = err
			return
		}
		copy(call.data[offset:], data)
		offset += count
	}
}

// Background marks reads made by a normal sequential capture sink. It does not
// change the source's identity or lower the priority of concurrent Guest reads.
func Background(ctx context.Context) context.Context {
	return livepriority.Background(ctx, nil)
}

func readPriority(ctx context.Context) uint8 {
	if livepriority.IsBackground(ctx) {
		return 1
	}
	return 0
}

func (s *Session) chunkSize(priority uint8) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if priority == 1 && s.demandReaders > 0 {
		return 64 << 10
	}
	return MaxRead
}
