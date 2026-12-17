package holder

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/internal/livepriority"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

// Backend borrows content from the fixed task inventory. Owner handles do not
// count as external readers and must not prevent cancellation of their task.
type Backend interface {
	Open(context.Context, string) (fetch.Stream, Metadata, error)
	Changed(string) <-chan struct{}
	Delete(context.Context, string) error
}

type Service struct {
	store    *Store
	backend  Backend
	provider Provider
	listener *net.UnixListener
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	once     sync.Once
	mu       sync.Mutex
	sessions map[string]map[*net.UnixConn]context.CancelFunc
}

func Listen(store *Store, owner string, backend Backend) (*Service, error) {
	if store == nil || backend == nil || !resource.ValidClientID(owner) {
		return nil, ErrProtocol
	}
	identity, err := resource.IdentifyProcess(os.Getpid())
	if err != nil {
		return nil, err
	}
	p := Provider{Ref: "@kuasar.holder." + owner, Peer: &identity}
	l, err := net.ListenUnix("unix", &net.UnixAddr{Net: "unix", Name: p.Ref})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Service{store: store, backend: backend, provider: p, listener: l, ctx: ctx, cancel: cancel, sessions: map[string]map[*net.UnixConn]context.CancelFunc{}}
	s.wg.Add(1)
	go s.accept()
	return s, nil
}
func (s *Service) Provider() Provider { return s.provider }
func (s *Service) accept() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.AcceptUnix()
		if err != nil {
			return
		}
		s.wg.Add(1)
		go func() { defer s.wg.Done(); s.serve(conn) }()
	}
}
func (s *Service) Close() error {
	s.once.Do(func() { s.cancel(); s.listener.Close() })
	s.wg.Wait()
	return nil
}

func (s *Service) EndObject(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, cancel := range s.sessions[id] {
		cancel()
	}
}

func (s *Service) serve(conn *net.UnixConn) {
	defer conn.Close()
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	_, uid, err := peerIdentity(conn)
	if err != nil || uid != uint32(os.Geteuid()) {
		return
	}
	// Only the initial handshake has a deadline. Foreground range reads may
	// legitimately wait for a remote source and use the connection lifetime.
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	m, err := readHeader(conn)
	if err != nil {
		return
	}
	liveOpen := m.Type == "open-live"
	disk := m.Type == "open-disk"
	if !liveOpen && !disk && m.Type != "open" && m.Type != "delete" && m.Type != "save-status" {
		_ = writeFrame(conn, message{Type: "error", Code: "PROTOCOL"}, nil)
		return
	}
	if m.Type == "save-status" {
		r, err := s.store.Read(m.ArtifactID)
		if err == nil && (r.Deleted || r.Deleting) {
			err = ErrDeleted
		}
		if err == nil && !r.Complete && (r.Provider == nil || r.Provider.Ref != s.provider.Ref || r.Provider.Peer == nil || *r.Provider.Peer != *s.provider.Peer) {
			err = ErrStale
		}
		if err != nil {
			_ = writeFrame(conn, message{Type: "error", Code: errorCode(err)}, nil)
			return
		}
		failure := ""
		if !r.Complete {
			failure = r.Error
			if backend, ok := s.backend.(interface{ SaveError(string) string }); ok {
				if current := backend.SaveError(r.ID); current != "" {
					failure = current
				}
			}
		}
		_ = writeFrame(conn, message{Type: "save-state", SaveError: failure}, nil)
		return
	}
	_ = conn.SetDeadline(time.Time{})
	if m.Type == "delete" {
		r, err := s.store.Read(m.ArtifactID)
		if err == nil && (!r.Deleting || r.Owner != s.provider.Ref[len("@kuasar.holder."):]) {
			err = ErrConflict
		}
		if err == nil {
			err = s.backend.Delete(ctx, r.ID)
		}
		if err != nil {
			_ = writeFrame(conn, message{Type: "error", Code: errorCode(err)}, nil)
		} else {
			_ = writeFrame(conn, message{Type: "deleted"}, nil)
		}
		return
	}
	guard, r, err := s.store.Protect(m.ArtifactID)
	if err != nil {
		_ = writeFrame(conn, message{Type: "error", Code: errorCode(err)}, nil)
		return
	}
	defer guard.Close()
	if disk && r.Origin.Kind != "disk" || liveOpen && r.Origin.Kind != "live" {
		_ = writeFrame(conn, message{Type: "error", Code: "CONFLICT"}, nil)
		return
	}
	if r.Complete {
		_ = writeFrame(conn, message{Type: "source", Provider: r.Provider, Metadata: r.Metadata}, nil)
		return
	}
	if r.Provider == nil || r.Provider.Ref != s.provider.Ref || r.Provider.Peer == nil || *r.Provider.Peer != *s.provider.Peer {
		_ = writeFrame(conn, message{Type: "error", Code: "STALE"}, nil)
		return
	}
	s.mu.Lock()
	if s.sessions[r.ID] == nil {
		s.sessions[r.ID] = map[*net.UnixConn]context.CancelFunc{}
	}
	s.sessions[r.ID][conn] = cancel
	s.mu.Unlock()
	defer func() { s.mu.Lock(); delete(s.sessions[r.ID], conn); s.mu.Unlock() }()
	// Detect disconnects even while OPEN waits for upstream metadata. Without
	// this receiver a canceled opening reader could pin a task indefinitely.
	requestsIn := make(chan message)
	received := make(chan struct{})
	go func() {
		defer close(received)
		defer cancel()
		for {
			next, err := readHeader(conn)
			if err != nil {
				return
			}
			select {
			case requestsIn <- next:
			case <-ctx.Done():
				return
			}
		}
	}()
	defer func() { cancel(); conn.Close(); <-received }()
	source, metadata, err := s.backend.Open(ctx, r.ID)
	if err != nil {
		_ = writeFrame(conn, message{Type: "error", Code: errorCode(err)}, nil)
		return
	}
	defer source.Close()
	if metadata.Validate() != nil || source.Size() != metadata.Size {
		_ = writeFrame(conn, message{Type: "error", Code: "PROTOCOL"}, nil)
		return
	}
	lazy := liveOpen && carrier.DiskRole(metadata.Role)
	var presence []byte
	if disk {
		presence, err = diskPresence(ctx, source)
		if err == nil && presence == nil {
			err = ErrProtocol
		}
		if err != nil {
			_ = writeFrame(conn, message{Type: "error", Code: errorCode(err)}, nil)
			return
		}
	}
	var sendMu sync.Mutex
	send := func(m message, b []byte) error { sendMu.Lock(); defer sendMu.Unlock(); return writeFrame(conn, m, b) }
	if err = send(message{Type: "source", Provider: &s.provider, Metadata: &metadata}, nil); err != nil {
		return
	}
	if disk {
		for start := uint64(0); start < uint64(len(presence)); {
			b := presence[start:min(start+MaxRead, uint64(len(presence)))]
			if err = send(message{Type: "presence", Offset: &start, Bytes: uint32(len(b))}, b); err != nil {
				return
			}
			start += uint64(len(b))
		}
	} else if !lazy {
		if err = encodeLayouts(live.Background(ctx), source, func(b []byte) error { return send(message{Type: "layout", Bytes: uint32(len(b))}, b) }); err != nil {
			return
		}
	}
	// Send the entire initial bitmap or layout before any change notification.
	var workers sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		select {
		case <-ctx.Done():
			return
		case <-s.backend.Changed(r.ID):
		}
		latest, err := s.store.Read(r.ID)
		if err == nil && latest.Complete && latest.Provider != nil {
			if err = send(message{Type: "source", Provider: latest.Provider}, nil); err != nil {
				cancel()
			}
		} else {
			cancel()
		}
	}()
	defer func() { cancel(); workers.Wait() }()
	var requestsMu sync.Mutex
	type pending struct {
		stop   context.CancelFunc
		demand chan struct{}
	}
	requests := map[uint64]*pending{}
	var lastID uint64
	for {
		var m message
		select {
		case m = <-requestsIn:
		case <-ctx.Done():
			return
		}
		if lazy && (m.Type == "cancel" || m.Type == "promote") && *m.ID <= lastID {
			requestsMu.Lock()
			if p := requests[*m.ID]; p != nil {
				if m.Type == "cancel" {
					p.stop()
				} else if p.demand != nil {
					close(p.demand)
					p.demand = nil
				}
			}
			requestsMu.Unlock()
			continue
		}
		query := disk && m.Type == "get-layout" || lazy && m.Type == "get-runs"
		if !query && m.Type != "read" || m.ID == nil || m.Offset == nil || m.Background && !lazy {
			_ = send(message{Type: "error", Code: "PROTOCOL"}, nil)
			return
		}
		id, off, length := *m.ID, *m.Offset, m.Length
		requestsMu.Lock()
		invalid := id <= lastID || len(requests) >= MaxPending
		outOfRange := off >= source.Size() || uint64(length) > source.Size()-off
		if invalid {
			requestsMu.Unlock()
			_ = send(message{Type: "error", ID: &id, Code: "PROTOCOL"}, nil)
			return
		}
		lastID = id
		if outOfRange {
			requestsMu.Unlock()
			if err := send(message{Type: "error", ID: &id, Code: "RANGE"}, nil); err != nil {
				return
			}
			continue
		}
		request, stop := context.WithCancel(ctx)
		p := &pending{stop: stop}
		if m.Background {
			if m.Type == "get-runs" {
				p.demand = make(chan struct{})
			}
			request = livepriority.Background(request, p.demand)
		}
		requests[id] = p
		requestsMu.Unlock()
		workers.Add(1)
		go func() {
			defer workers.Done()
			defer stop()
			var body []byte
			var err error
			reply := "data"
			if query {
				reply = "disk-layout"
				end := off + uint64(length)
				var next uint64
				if lazy {
					// Return only the first run. Walking the tail could trigger
					// more foreground GET_RUNS calls than the follower asked for.
					body, next, err = carrier.EncodeRuns(request, source, off, end, 1, 0)
				} else {
					body, next, err = encodeLayoutRange(request, source, off, end, true)
				}
				if err == nil && disk && next != end {
					err = ErrProtocol
				}
			} else {
				body = make([]byte, length)
				var n int
				n, err = source.ReadAt(request, body, off)
				if err == nil && n != len(body) {
					err = io.ErrUnexpectedEOF
				}
			}
			// Never hold the frame writer while performing source I/O. Keep
			// admission serialized with reply completion: the peer may receive
			// the body and submit its next request before Write returns here.
			requestsMu.Lock()
			if err != nil {
				err = send(message{Type: "error", ID: &id, Code: errorCode(err)}, nil)
			} else {
				err = send(message{Type: reply, ID: &id, Bytes: uint32(len(body))}, body)
			}
			delete(requests, id)
			requestsMu.Unlock()
			if err != nil && !errors.Is(err, net.ErrClosed) {
				cancel()
			}
		}()
	}
}
