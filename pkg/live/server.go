package live

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/internal/livepriority"
	"golang.org/x/net/http2"
)

// Artifact is one pinned immutable version. Source and every Run it returns
// must support concurrent random reads. Close releases this registration's pin
// after its last read, never another registration's reader.
type Artifact struct {
	Metadata Metadata
	Source   sparse.Source
	Close    func() error
}

type OpenArtifact func(context.Context) (*Artifact, error)

type Server struct {
	key, scope [32]byte
	objects    map[string]OpenArtifact
	maxStreams uint32
}

func NewServer(key [32]byte, objects map[string]OpenArtifact, maxStreams uint32) (*Server, error) {
	copy := make(map[string]OpenArtifact, len(objects))
	refs := make([]string, 0, len(objects))
	for ref, open := range objects {
		if open == nil {
			return nil, errors.New("live: missing artifact opener")
		}
		copy[ref] = open
		refs = append(refs, ref)
	}
	sort.Strings(refs)
	scope, err := Scope(refs)
	if err != nil {
		return nil, err
	}
	if len(refs) == 0 {
		return nil, errors.New("live: empty service inventory")
	}
	if maxStreams == 0 || maxStreams > math.MaxInt32 {
		// Go 1.27 defaults to 250 for both zero and values above MaxInt32.
		// MaxInt32 covers every possible client stream on a connection:
		// clients use only the odd IDs in the 31-bit stream ID space.
		maxStreams = math.MaxInt32
	}
	return &Server{key: key, scope: scope, objects: copy, maxStreams: maxStreams}, nil
}

func (s *Server) Scope() [32]byte { return s.scope }

// ServeConn takes ownership of conn, authenticates it once and runs one H2
// server. Listener admission and session timeouts belong to the service owner.
func (s *Server) ServeConn(ctx context.Context, conn net.Conn) error {
	defer conn.Close()
	tunnel, err := AuthenticateServer(ctx, conn, s.key, s.scope)
	if err != nil {
		return err
	}
	s.serveAuthenticated(ctx, tunnel)
	return nil
}

func (s *Server) serveAuthenticated(ctx context.Context, conn net.Conn) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	queue := newWorkQueue(ctx, 4)
	defer queue.close()
	server := &http2.Server{MaxConcurrentStreams: s.maxStreams}
	server.ServeConn(conn, &http2.ServeConnOpts{Context: ctx, BaseConfig: &http.Server{MaxHeaderBytes: MaxJSON}, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { s.serveArtifact(queue, w, r) })})
}

type serverResponse struct {
	frame   Frame
	written func()
}

type serverRead struct {
	demand   chan struct{}
	cancel   context.CancelFunc
	priority atomic.Uint32
}

type serverStream struct {
	ctx          context.Context
	cancel       context.CancelFunc
	artifact     *Artifact
	queue        *workQueue
	out          chan serverResponse
	failed       chan error
	priority     atomic.Uint32
	layoutOwner  byte
	layoutDemand chan struct{}
	ranged       bool
	mu           sync.Mutex
	reads        map[uint64]*serverRead
	lastID       uint64
	wg           sync.WaitGroup
}

func (s *Server) serveArtifact(queue *workQueue, w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != ArtifactPath || r.URL.RawQuery != "" || r.Host != Authority || r.Header.Get("Content-Type") != "application/octet-stream" {
		http.Error(w, "invalid live artifact request", http.StatusBadRequest)
		return
	}
	f, err := ReadFrame(r.Body)
	if err != nil {
		http.Error(w, "invalid registration", http.StatusBadRequest)
		return
	}
	registration, err := parseRegistration(f)
	if err != nil {
		http.Error(w, "invalid registration", http.StatusBadRequest)
		return
	}
	open := s.objects[registration.Ref]
	if open == nil {
		http.Error(w, "artifact unavailable", http.StatusForbidden)
		return
	}
	artifact, err := open(r.Context())
	if err != nil {
		http.Error(w, "artifact unavailable", http.StatusForbidden)
		return
	}
	if artifact == nil || artifact.Source == nil || artifact.Close == nil {
		if artifact != nil && artifact.Close != nil {
			_ = artifact.Close()
		}
		http.Error(w, "artifact unavailable", http.StatusForbidden)
		return
	}
	if artifact.Metadata.Ref != registration.Ref || artifact.Metadata.Size != artifact.Source.Size() || artifact.Metadata.Validate() != nil {
		_ = artifact.Close()
		http.Error(w, "artifact unavailable", http.StatusForbidden)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	stream := &serverStream{ctx: ctx, cancel: cancel, artifact: artifact, queue: queue, out: make(chan serverResponse, MaxPending+2), failed: make(chan error, 1), reads: map[uint64]*serverRead{}}
	stream.priority.Store(uint32(registration.Priority))
	if registration.Priority != 0 {
		stream.layoutDemand = make(chan struct{})
	}
	defer func() {
		cancel()
		_ = r.Body.Close()
		// The HTTP handler may finish before a canceled backing read returns.
		// Its source pin outlives that read without blocking other streams.
		go func() { stream.wg.Wait(); _ = artifact.Close() }()
	}()
	w.Header().Set("Content-Type", "application/octet-stream")
	if h := r.Header.Values(layoutHeader); len(h) == 1 && h[0] == rangeLayout && carrier.DiskRole(artifact.Metadata.Role) {
		stream.ranged = true
		w.Header().Set(layoutHeader, rangeLayout)
	}
	w.WriteHeader(http.StatusOK)
	meta, err := jsonFrame(MetaOp, 0, artifact.Metadata)
	if err != nil || WriteFrame(w, meta) != nil {
		return
	}
	if err = http.NewResponseController(w).Flush(); err != nil {
		return
	}
	if !stream.ranged && !registration.HaveLayout && artifact.Metadata.Size != 0 {
		stream.wg.Add(1)
		go func() { defer stream.wg.Done(); stream.sendLayout() }()
	}
	stream.wg.Add(1)
	go func() {
		defer stream.wg.Done()
		if err := stream.receive(r.Body); err != nil {
			select {
			case stream.failed <- err:
			case <-ctx.Done():
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-stream.failed:
			panic(http.ErrAbortHandler)
		case response := <-stream.out:
			if response.written != nil {
				response.written()
			}
			if err := WriteFrame(w, response.frame); err != nil {
				return
			}
			if err := http.NewResponseController(w).Flush(); err != nil {
				return
			}
			if response.frame.Op == ReleasedOp || response.frame.Op == ErrorOp && response.frame.ID == 0 {
				return
			}
		}
	}
}

func (s *serverStream) send(f Frame, written func()) bool {
	select {
	case s.out <- serverResponse{f, written}:
		return true
	case <-s.ctx.Done():
		return false
	}
}

func (s *serverStream) sendLayout() {
	var offset uint64
	for offset < s.artifact.Metadata.Size {
		start := offset
		work := &work{ctx: s.ctx, owner: &s.layoutOwner, promotion: &s.priority, bytes: 9*MaxRuns + 10, run: func() Frame {
			ctx := s.ctx
			if s.priority.Load() != 0 {
				ctx = livepriority.Background(ctx, s.layoutDemand)
			}
			b, next, err := carrier.EncodeRuns(ctx, s.artifact.Source, start, s.artifact.Metadata.Size, MaxRuns, 0)
			if err != nil {
				return errorFrame(0, "INTEGRITY")
			}
			offset = next
			return Frame{Op: RunsOp, Payload: b}
		}}
		frame := <-s.queue.submit(work)
		if !s.send(frame, nil) || frame.Op == ErrorOp {
			return
		}
	}
}

func (s *serverStream) receive(body io.Reader) error {
	for {
		f, err := ReadFrame(body)
		if err != nil {
			return err
		}
		switch f.Op {
		case PromoteOp:
			if len(f.Payload) != 0 || f.ID > s.lastID || f.ID != 0 && !s.ranged {
				return ErrProtocol
			}
			if f.ID != 0 {
				s.mu.Lock()
				op := s.reads[f.ID]
				s.mu.Unlock()
				if op != nil && op.priority.Swap(0) != 0 {
					if op.demand != nil {
						close(op.demand)
					}
					s.queue.promote(&op.priority)
				}
				continue
			}
			if s.priority.Swap(0) != 0 {
				if s.layoutDemand != nil {
					close(s.layoutDemand)
				}
				s.queue.promote(&s.layoutOwner)
			}
		case ReadOp, getRunsOp:
			mode := dataOnly
			if f.Op == getRunsOp {
				if !s.ranged {
					return ErrProtocol
				}
				mode = runsOnly
				if len(f.Payload) == 14 && f.Payload[13] == 1 {
					mode = runsOrData
					f.Payload = f.Payload[:13]
				}
				f.Op = ReadOp
			}
			r, err := parseRead(f)
			if err != nil || f.ID <= s.lastID || mode == runsOrData && r.priority != 0 {
				return ErrProtocol
			}
			s.lastID = f.ID
			s.mu.Lock()
			busy := len(s.reads) >= MaxPending
			if busy {
				s.mu.Unlock()
				if !s.send(errorFrame(f.ID, "BUSY"), nil) {
					return s.ctx.Err()
				}
				continue
			}
			ctx, cancel := context.WithCancel(s.ctx)
			op := &serverRead{cancel: cancel}
			if s.ranged && r.priority != 0 {
				op.demand = make(chan struct{})
			}
			op.priority.Store(uint32(r.priority))
			s.reads[f.ID] = op
			s.mu.Unlock()
			s.wg.Add(1)
			go func() { defer s.wg.Done(); s.read(ctx, f.ID, r, mode, op) }()
		case CancelOp:
			if f.ID == 0 || len(f.Payload) != 0 {
				return ErrProtocol
			}
			s.mu.Lock()
			op := s.reads[f.ID]
			s.mu.Unlock()
			if op != nil {
				op.cancel()
			}
		case ReleaseOp:
			if f.ID != 0 || len(f.Payload) != 1 || f.Payload[0] > 1 {
				return ErrProtocol
			}
			s.mu.Lock()
			pending := len(s.reads)
			s.mu.Unlock()
			if pending != 0 {
				return ErrProtocol
			}
			// Normal release consumes END_STREAM before returning its ACK.
			var extra [1]byte
			if n, err := body.Read(extra[:]); n != 0 || err != io.EOF {
				return ErrProtocol
			}
			s.send(Frame{Op: ReleasedOp}, nil)
			return nil
		default:
			return ErrProtocol
		}
	}
}

func (s *serverStream) read(ctx context.Context, id uint64, r readRequest, mode requestMode, op *serverRead) {
	budget, limit := uint64(r.length), uint32(MaxRead)
	if mode == runsOnly {
		budget, limit = layoutBudget, layoutWindow
	} else if mode == runsOrData {
		budget = max(budget, layoutBudget)
	}
	w := &work{ctx: ctx, owner: s, promotion: &op.priority, bytes: budget, run: func() Frame {
		// Recheck after dequeue so a promoted lookup also runs at the
		// correct priority on a cascading upstream.
		requestCtx := ctx
		if op.priority.Load() != 0 {
			requestCtx = livepriority.Background(ctx, op.demand)
		}
		if r.length == 0 || r.length > limit || r.offset >= s.artifact.Metadata.Size || uint64(r.length) > s.artifact.Metadata.Size-r.offset {
			return errorFrame(id, "RANGE")
		}
		end := r.offset + uint64(r.length)
		if mode == runsOnly {
			b, _, err := carrier.EncodeRuns(requestCtx, s.artifact.Source, r.offset, end, MaxRuns, 0)
			if ctx.Err() != nil {
				return errorFrame(id, "CANCELLED")
			}
			if errors.Is(err, carrier.ErrLayout) || errors.Is(err, ErrProtocol) {
				return errorFrame(0, "INTEGRITY")
			}
			if err != nil {
				return errorFrame(id, "IO")
			}
			return Frame{Op: RunsOp, ID: id, Payload: b}
		}
		// An already advertised Data interval may span multiple physical runs
		// after localization. Never read through a Hole or an explicit Zero.
		data := make([]byte, 8+int(r.length))
		binary.BigEndian.PutUint64(data[:8], r.offset)
		for off := r.offset; off < end; {
			run, err := carrier.RunAtContext(requestCtx, s.artifact.Source, off, end-off)
			if ctx.Err() != nil {
				return errorFrame(id, "CANCELLED")
			}
			if err != nil || run == nil {
				return errorFrame(id, "IO")
			}
			if run.Offset() != off || run.End() <= off || run.End() > end || run.Kind() > sparse.Data {
				return errorFrame(0, "INTEGRITY")
			}
			if mode == runsOrData && (run.Kind() != sparse.Data || run.End() != end) {
				// A short or non-Data run is a normal layout reply. Never
				// interpret an IO or validation error as a sparse result.
				b := binary.BigEndian.AppendUint64(nil, off)
				b = binary.BigEndian.AppendUint16(b, 1)
				b = append(b, byte(run.Kind()))
				b = binary.BigEndian.AppendUint64(b, run.End()-off)
				return Frame{Op: RunsOp, ID: id, Payload: b}
			}
			if run.Kind() != sparse.Data {
				return errorFrame(id, "RANGE")
			}
			b := data[8+off-r.offset : 8+run.End()-r.offset]
			n, err := run.ReadAt(requestCtx, b, 0)
			if ctx.Err() != nil {
				return errorFrame(id, "CANCELLED")
			}
			if err != nil || n != len(b) {
				return errorFrame(id, "IO")
			}
			off = run.End()
		}
		return Frame{Op: DataOp, ID: id, Payload: data}
	}}
	f := <-s.queue.submit(w)
	if f.ID == 0 && ctx.Err() != nil {
		f = errorFrame(id, "CANCELLED")
	}
	s.send(f, func() {
		s.mu.Lock()
		op := s.reads[id]
		delete(s.reads, id)
		s.mu.Unlock()
		if op != nil {
			op.cancel()
		}
	})
}
