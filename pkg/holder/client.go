package holder

import (
	"context"
	"errors"
	"io"
	"net"
	"sort"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/internal/livepriority"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"golang.org/x/sys/unix"
)

// LocalOpener uses the ordinary artifact reader, including its normal metadata
// and integrity validation. A completed but missing/corrupt artifact is an
// error; this function must not download a replacement.
type LocalOpener func(context.Context, Record) (fetch.Stream, error)

type readResult struct {
	data []byte
	err  error
}
type pendingRead struct {
	layout bool
	size   uint32
	result chan readResult
}

// rpcSource owns all response buffers. Cancellation abandons only a caller's
// wait: the receiver still consumes the complete response and releases its slot.
type rpcSource struct {
	conn      net.Conn
	metadata  Metadata
	layout    []layoutRun
	presence  []byte
	lazy      bool
	window    []layoutRun // last validated disk query, protected by mu
	writeMu   sync.Mutex
	mu        sync.Mutex
	pending   map[uint64]*pendingRead
	next      uint64
	err       error
	done      chan struct{}
	received  chan struct{}
	available chan struct{} // closed when a terminal reply frees a pending slot
	changed   chan struct{}
}

func peerIdentity(conn *net.UnixConn) (resource.ProcessIdentity, uint32, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return resource.ProcessIdentity{}, 0, err
	}
	var cred *unix.Ucred
	var controlErr error
	if err = raw.Control(func(fd uintptr) { cred, controlErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) }); err != nil {
		return resource.ProcessIdentity{}, 0, err
	}
	if controlErr != nil {
		return resource.ProcessIdentity{}, 0, controlErr
	}
	identity, err := resource.IdentifyProcess(int(cred.Pid))
	return identity, cred.Uid, err
}

func dialProvider(ctx context.Context, p Provider) (*net.UnixConn, error) {
	if p.Peer == nil || p.Peer.Validate() != nil {
		return nil, ErrStale
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", p.Ref)
	if err != nil {
		return nil, err
	}
	u, ok := conn.(*net.UnixConn)
	if !ok {
		conn.Close()
		return nil, ErrProtocol
	}
	actual, _, err := peerIdentity(u)
	if err != nil || actual != *p.Peer {
		u.Close()
		return nil, errors.Join(ErrStale, err)
	}
	return u, nil
}

var errLegacyOpen = errors.New("holder: peer closed before extended OPEN reply")

func connectSource(ctx context.Context, store *Store, r Record) (*rpcSource, *Provider, error) {
	if r.Origin.Kind == "disk" || r.Origin.Kind == "live" {
		source, redirect, err := openRPC(ctx, r, "open-"+r.Origin.Kind)
		if err != errLegacyOpen {
			return source, redirect, err
		}
		// A completed activation may also close without a reply. Never
		// dial a retired provider while waiting for an obsolete OPEN.
		if r.Origin.Kind == "live" {
			latest, readErr := store.Read(r.ID)
			if readErr != nil || latest.Complete || latest.Deleting || !activatedOrigin(r.Origin, latest.Origin) {
				return nil, nil, errors.Join(err, readErr)
			}
		}
		// Older holders close on an unknown opcode without sending any
		// response. Retry OPEN once against the same verified process.
	}
	return openRPC(ctx, r, "open")
}

func openRPC(ctx context.Context, r Record, op string) (*rpcSource, *Provider, error) {
	if r.Provider == nil {
		return nil, nil, ErrUnavailable
	}
	conn, err := dialProvider(ctx, *r.Provider)
	if err != nil {
		return nil, nil, err
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	keep := false
	defer func() {
		stop()
		if !keep {
			conn.Close()
		}
	}()
	if err = writeFrame(conn, message{Version: Version, Type: op, ArtifactID: r.ID}, nil); err != nil {
		return nil, nil, err
	}
	// Count both the length prefix and the JSON body. Even a partial
	// response rules out a legacy retry.
	header := &io.LimitedReader{R: conn, N: 4 + MaxJSON}
	m, err := readHeader(header)
	if err != nil {
		if op != "open" && header.N == 4+MaxJSON && err == io.EOF && ctx.Err() == nil {
			return nil, nil, errLegacyOpen
		}
		return nil, nil, err
	}
	if m.Type == "error" {
		return nil, nil, codeError(m.Code)
	}
	if m.Type != "source" || m.Metadata == nil {
		return nil, nil, ErrProtocol
	}
	if r.Metadata != nil && *r.Metadata != *m.Metadata {
		return nil, nil, ErrConflict
	}
	if m.Provider.Peer == nil {
		return nil, m.Provider, nil
	}
	if *m.Provider.Peer != *r.Provider.Peer || m.Provider.Ref != r.Provider.Ref {
		return nil, nil, ErrStale
	}
	s := &rpcSource{conn: conn, metadata: *m.Metadata, pending: map[uint64]*pendingRead{}, done: make(chan struct{}), received: make(chan struct{}), changed: make(chan struct{}, 1)}
	if op == "open-live" && carrier.DiskRole(s.metadata.Role) {
		s.lazy = true
	} else if op == "open-disk" {
		s.presence, err = readDiskPresence(conn, s.Size())
		if err != nil {
			return nil, nil, err
		}
	} else {
		var covered uint64
		for covered < s.Size() {
			m, err = readHeader(conn)
			if err != nil {
				return nil, nil, err
			}
			if m.Type != "layout" {
				return nil, nil, ErrProtocol
			}
			body := make([]byte, m.Bytes)
			if _, err = io.ReadFull(conn, body); err != nil {
				return nil, nil, err
			}
			var runs []layoutRun
			runs, covered, err = decodeLayout(body, covered, s.Size())
			if err != nil {
				return nil, nil, err
			}
			s.layout = append(s.layout, runs...)
		}
	}
	if !stop() || ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	keep = true
	go s.receive()
	return s, nil, nil
}

func (s *rpcSource) fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return
	}
	s.err = err
	close(s.done)
	s.conn.Close()
}
func (s *rpcSource) receive() {
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		// A body read has actually returned before its buffer/slot is released.
		for id, p := range s.pending {
			p.result <- readResult{err: s.err}
			delete(s.pending, id)
		}
		close(s.received)
	}()
	for {
		m, err := readHeader(s.conn)
		if err != nil {
			s.fail(err)
			return
		}
		if m.Type == "source" {
			if m.Provider.Peer != nil || m.Metadata != nil {
				s.fail(ErrProtocol)
				return
			}
			select {
			case s.changed <- struct{}{}:
			default:
			}
			continue
		}
		if (m.Type != "data" && m.Type != "disk-layout" && m.Type != "error") || m.ID == nil {
			s.fail(ErrProtocol)
			return
		}
		s.mu.Lock()
		p := s.pending[*m.ID]
		s.mu.Unlock()
		if p == nil {
			s.fail(ErrProtocol)
			return
		}
		result := readResult{}
		if m.Type != "error" {
			if (m.Type == "disk-layout") != p.layout || !p.layout && m.Bytes != p.size {
				s.fail(ErrProtocol)
				return
			}
			result.data = make([]byte, m.Bytes)
			if _, err = io.ReadFull(s.conn, result.data); err != nil {
				s.fail(err)
				return
			}
		} else {
			result.err = codeError(m.Code)
		}
		s.mu.Lock()
		if s.err == nil {
			delete(s.pending, *m.ID)
			p.result <- result
			if s.available != nil {
				close(s.available)
				s.available = nil
			}
		}
		s.mu.Unlock()
	}
}
func (s *rpcSource) request(ctx context.Context, op string, off uint64, length uint32) ([]byte, error) {
	// Match Live registration admission. A background caller must not
	// consume the last slot before a foreground request even reaches Live.
	var background bool
	var demand <-chan struct{}
	for {
		s.writeMu.Lock()
		if err := ctx.Err(); err != nil {
			s.writeMu.Unlock()
			return nil, err
		}
		s.mu.Lock()
		if s.err != nil {
			err := s.err
			s.mu.Unlock()
			s.writeMu.Unlock()
			return nil, err
		}
		limit := MaxPending
		background = s.lazy && livepriority.IsBackground(ctx)
		if background {
			limit--
			if op == "get-runs" {
				demand = livepriority.Demand(ctx)
			}
		}
		if len(s.pending) < limit {
			break
		}
		if s.available == nil {
			s.available = make(chan struct{})
		}
		available := s.available
		s.mu.Unlock()
		s.writeMu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.done:
			return nil, s.failure()
		case <-available:
		case <-demand:
		}
		demand = nil
	}
	s.next++
	id := s.next
	if id == 0 {
		s.mu.Unlock()
		s.writeMu.Unlock()
		s.fail(ErrProtocol)
		return nil, ErrProtocol
	}
	p := &pendingRead{size: length, layout: op == "get-layout" || op == "get-runs", result: make(chan readResult, 1)}
	s.pending[id] = p
	s.mu.Unlock()
	err := writeFrame(s.conn, message{Type: op, ID: &id, Offset: &off, Length: p.size, Background: background}, nil)
	s.writeMu.Unlock()
	if err != nil {
		s.fail(err)
	}
	// Neither control frame owns another slot. The pump retains this ID
	// until its terminal response, even when the caller has left.
	control := func(typ string) {
		s.writeMu.Lock()
		err := writeFrame(s.conn, message{Type: typ, ID: &id}, nil)
		s.writeMu.Unlock()
		if err != nil {
			s.fail(err)
		}
	}
	for {
		select {
		case <-demand:
			demand = nil
			control("promote")
		case <-ctx.Done():
			if s.lazy {
				control("cancel")
			}
			return nil, ctx.Err()
		case r := <-p.result:
			if r.err != nil {
				return nil, r.err
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return r.data, nil
		}
	}
}
func (s *rpcSource) failure() error { s.mu.Lock(); defer s.mu.Unlock(); return s.err }
func (s *rpcSource) Size() uint64   { return s.metadata.Size }
func (s *rpcSource) RunAt(off, limit uint64) (sparse.Run, error) {
	return s.RunAtContext(context.Background(), off, limit)
}
func (s *rpcSource) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if off >= s.Size() {
		return nil, io.EOF
	}
	if limit == 0 {
		return nil, ErrProtocol
	}
	if s.lazy {
		end := carrier.LayoutWindowEnd(off, off+min(limit, s.Size()-off), maxLiveLayout)
		b, err := s.request(ctx, "get-runs", off, uint32(end-off))
		if err != nil {
			return nil, err
		}
		runs, _, err := decodeLayout(b, off, end)
		if err != nil || len(runs) != 1 {
			s.fail(ErrProtocol)
			return nil, ErrProtocol
		}
		return rpcRun{s, off, runs[0].end, runs[0].kind}, nil
	}
	if s.presence != nil {
		return s.diskRun(ctx, off, min(limit, s.Size()-off))
	}
	i := sort.Search(len(s.layout), func(i int) bool { return s.layout[i].end > off })
	if i == len(s.layout) {
		return nil, ErrProtocol
	}
	return rpcRun{s, off, off + min(limit, s.layout[i].end-off), s.layout[i].kind}, nil
}
func (s *rpcSource) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(b) == 0 && off <= s.Size() {
		return 0, nil
	}
	if off >= s.Size() {
		return 0, io.EOF
	}
	length := int(min(uint64(len(b)), s.Size()-off))
	n := 0
	for n < length {
		count := min(length-n, MaxRead)
		if s.presence == nil && !s.lazy {
			r, err := s.RunAt(off+uint64(n), uint64(count))
			if err != nil {
				return n, err
			}
			count = int(r.End() - r.Offset())
			if r.Kind() != sparse.Data {
				clear(b[n : n+count])
				n += count
				continue
			}
		}
		// The local disk source reads through holes and explicit zeroes.
		// A byte read never needs to request layout first.
		data, err := s.request(ctx, "read", off+uint64(n), uint32(count))
		if err != nil {
			return n, err
		}
		copy(b[n:n+count], data)
		n += count
	}
	if n < len(b) {
		return n, io.EOF
	}
	return n, nil
}
func (s *rpcSource) Close() error { s.fail(io.ErrClosedPipe); <-s.received; return nil }

type rpcRun struct {
	s          *rpcSource
	start, end uint64
	kind       sparse.RunKind
}

func (r rpcRun) Offset() uint64       { return r.start }
func (r rpcRun) End() uint64          { return r.end }
func (r rpcRun) Kind() sparse.RunKind { return r.kind }
func (r rpcRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if off > r.end-r.start || uint64(len(b)) > r.end-r.start-off {
		return 0, ErrProtocol
	}
	return r.s.ReadAt(ctx, b, r.start+off)
}

// activatedOrigin permits only the first authenticated scope fill for the
// same binding. It is shared by successful OPEN and completion/EOF recovery.
func activatedOrigin(before, after Origin) bool {
	if before.Kind == "live" && before.Scope == "" {
		before.Scope = after.Scope
	}
	return sameOrigin(before, after)
}

// Source keeps object reader protection across the RPC-to-local handoff.
// Closing it interrupts transport reads and never initiates a reconnect.
type Source struct {
	*live.SwitchingSource
	remote    *rpcSource
	guard     io.Closer
	mu        sync.Mutex
	closed    bool
	closeOnce sync.Once
	closeErr  error
	local     bool
	switchErr error
	changed   chan struct{}
	done      chan struct{}
	cancel    context.CancelFunc
}

func Open(ctx context.Context, store *Store, id string, local LocalOpener) (_ *Source, retErr error) {
	guard, r, err := store.Protect(id)
	if err != nil {
		return nil, err
	}
	defer func() {
		if retErr != nil {
			guard.Close()
		}
	}()
	if local == nil {
		return nil, ErrProtocol
	}
	var stream fetch.Stream
	var remote *rpcSource
	if r.Complete {
		stream, err = local(ctx, r)
	} else {
		var redirect *Provider
		remote, redirect, err = connectSource(ctx, store, r)
		if err != nil || redirect != nil {
			// A completed record is the authority even if its notification or
			// the connection disappeared. Do not probe/reconnect an old owner.
			latest, readErr := store.Read(id)
			if readErr != nil || !latest.Complete || latest.Deleting || !activatedOrigin(r.Origin, latest.Origin) {
				return nil, errors.Join(err, readErr, ErrUnavailable)
			}
			r = latest
			stream, err = local(ctx, r)
		} else {
			// First Live activation may have learned its authenticated scope
			// and metadata while OPEN was pending. Bind that exact committed
			// identity before exposing the newly verified source to callers.
			latest, readErr := store.Read(id)
			if readErr != nil || latest.Deleting || !activatedOrigin(r.Origin, latest.Origin) || latest.Metadata == nil || *latest.Metadata != remote.metadata {
				remote.Close()
				return nil, errors.Join(readErr, ErrConflict)
			}
			r = latest
			r.Metadata = &remote.metadata
			stream = remote
		}
	}
	if err != nil {
		return nil, err
	}
	if r.Metadata == nil {
		stream.Close()
		return nil, ErrProtocol
	}
	switcher, err := newHolderStream(ctx, r.Origin, *r.Metadata, stream)
	if err != nil {
		stream.Close()
		return nil, err
	}
	watchCtx, cancel := context.WithCancel(context.Background())
	s := &Source{SwitchingSource: switcher, remote: remote, guard: guard, local: remote == nil, changed: make(chan struct{}), done: make(chan struct{}), cancel: cancel}
	if remote != nil {
		go s.watch(watchCtx, store, r, local)
	} else {
		close(s.done)
	}
	return s, nil
}

func (s *Source) watch(ctx context.Context, store *Store, original Record, open LocalOpener) {
	defer close(s.done)
	select {
	case <-ctx.Done():
		return
	case <-s.remote.changed:
	case <-s.remote.done:
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return
	}
	r, err := store.Read(original.ID)
	if err == nil && (r.Deleting || !r.Complete || !sameOrigin(r.Origin, original.Origin) || r.Metadata == nil || *r.Metadata != *original.Metadata) {
		err = ErrUnavailable
	}
	var stream fetch.Stream
	if err == nil {
		stream, err = open(ctx, r)
	}
	// For a ranged follower the owner verified complete coverage before
	// Commit. The peer may already be gone; never fetch missing runs here.
	if err == nil && !s.remote.lazy {
		err = equalHolderLayout(ctx, original.Origin, s.SwitchingSource, stream)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		if stream != nil {
			stream.Close()
		}
		return
	}
	if err == nil {
		err = s.SwitchingSource.SwitchLocal(stream)
	}
	if err != nil {
		if stream != nil {
			stream.Close()
		}
		s.switchErr = err
	} else {
		s.local = true
	}
	close(s.changed)
}
func equalLayout(ctx context.Context, a, b sparse.Source) error {
	if a.Size() != b.Size() {
		return ErrConflict
	}
	for off := uint64(0); off < a.Size(); {
		x, err := carrier.RunAtContext(ctx, a, off, a.Size()-off)
		if err != nil {
			return err
		}
		y, err := carrier.RunAtContext(ctx, b, off, b.Size()-off)
		if err != nil {
			return err
		}
		if y == nil || x == nil || y.Offset() != off || x.Offset() != off || y.End() <= off || x.End() <= off || y.End() > b.Size() || x.End() > a.Size() || y.Kind() > sparse.Data || x.Kind() > sparse.Data || (x.Kind() == sparse.Hole) != (y.Kind() == sparse.Hole) {
			return ErrConflict
		}
		off = min(x.End(), y.End())
	}
	return nil
}
func (s *Source) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	s.mu.Lock()
	wasLocal := s.local
	s.mu.Unlock()
	n, err := s.SwitchingSource.ReadAt(ctx, b, off)
	if err == nil || errors.Is(err, io.EOF) && (off >= s.Size() || uint64(n) >= s.Size()-off) || ctx.Err() != nil || wasLocal {
		return n, err
	}
	if err = s.afterRemoteError(ctx, err); err != nil {
		return n, err
	}
	return s.SwitchingSource.ReadAt(ctx, b, off)
}

// A transport error can race the local completion notification. Only
// retry after watch has verified the completed record and switched.
func (s *Source) afterRemoteError(ctx context.Context, err error) error {
	s.mu.Lock()
	closed, local := s.closed, s.local
	s.mu.Unlock()
	if closed {
		return io.ErrClosedPipe
	}
	if !local {
		select {
		case <-s.remote.done:
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-s.done:
			}
		default:
			return err
		}
	}
	s.mu.Lock()
	closed, local, switchErr := s.closed, s.local, s.switchErr
	s.mu.Unlock()
	if closed {
		return io.ErrClosedPipe
	}
	if switchErr != nil {
		return switchErr
	}
	if !local {
		return err
	}
	return nil
}

func (s *Source) RunAt(off, limit uint64) (sparse.Run, error) {
	return s.RunAtContext(context.Background(), off, limit)
}

func (s *Source) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	s.mu.Lock()
	wasLocal := s.local
	s.mu.Unlock()
	r, err := s.SwitchingSource.RunAtContext(ctx, off, limit)
	if err != nil && ctx.Err() == nil && !wasLocal {
		if err = s.afterRemoteError(ctx, err); err == nil {
			r, err = s.SwitchingSource.RunAtContext(ctx, off, limit)
		}
	}
	if err != nil {
		return nil, err
	}
	return sourceRun{s, r}, nil
}

type sourceRun struct {
	s *Source
	sparse.Run
}

func (r sourceRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if off > r.End()-r.Offset() || uint64(len(b)) > r.End()-r.Offset()-off {
		return 0, ErrProtocol
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if r.Kind() != sparse.Data {
		clear(b)
		return len(b), nil
	}
	return r.s.ReadAt(ctx, b, r.Offset()+off)
}
func (s *Source) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.cancel()
		s.mu.Unlock()
		if s.remote != nil {
			s.remote.Close()
		}
		<-s.done
		s.SwitchingSource.Close()
		s.SwitchingSource.WaitClosed()
		s.closeErr = s.guard.Close()
	})
	return s.closeErr
}

// Delete requests execution of an already persisted deletion intent. The
// server independently reloads the intent; this RPC cannot authorize deletion.
func Delete(ctx context.Context, r Record) error {
	if !r.Deleting {
		return ErrConflict
	}
	if r.Deleted {
		return nil
	}
	if r.Provider == nil {
		return ErrUnavailable
	}
	conn, err := dialProvider(ctx, *r.Provider)
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	if err = writeFrame(conn, message{Version: Version, Type: "delete", ArtifactID: r.ID}, nil); err != nil {
		return err
	}
	m, err := readHeader(conn)
	if err != nil {
		return err
	}
	if m.Type == "error" {
		return codeError(m.Code)
	}
	if m.Type != "deleted" {
		return ErrProtocol
	}
	return nil
}

// ExecuteDeletion consumes an already-authorized intent. Both online GC and
// restart recovery use this core, after releasing the outer source fence.
func (s *Store) ExecuteDeletion(ctx context.Context, id string) error {
	r, err := s.Read(id)
	if err != nil {
		return err
	}
	if r.Deleted {
		return nil
	}
	if !r.Deleting {
		return ErrConflict
	}
	if r.Provider != nil && r.Provider.Peer != nil {
		err = Delete(ctx, r)
		if err == nil {
			return nil
		}
		if latest, e := s.Read(id); e == nil && latest.Deleted {
			return nil
		}
	}
	if e := ctx.Err(); e != nil {
		return e
	}
	// The nonblocking writer lock is physical exclusion, including a source
	// that died before it could publish its listener. Never infer it from EOF.
	return s.RecoverDeletion(id, s.CleanupOwned)
}
