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
	if maxStreams == 0 {
		// Do not impose a product stream cap. Zero in http2.Server would
		// select its library default rather than remove the limit.
		maxStreams = math.MaxUint32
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

type serverStream struct {
	ctx         context.Context
	cancel      context.CancelFunc
	artifact    *Artifact
	queue       *workQueue
	out         chan serverResponse
	failed      chan error
	priority    atomic.Uint32
	layoutOwner byte
	mu          sync.Mutex
	reads       map[uint64]context.CancelFunc
	lastID      uint64
	wg          sync.WaitGroup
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
	stream := &serverStream{ctx: ctx, cancel: cancel, artifact: artifact, queue: queue, out: make(chan serverResponse, MaxPending+2), failed: make(chan error, 1), reads: map[uint64]context.CancelFunc{}}
	stream.priority.Store(uint32(registration.Priority))
	defer func() {
		cancel()
		_ = r.Body.Close()
		// The HTTP handler may finish before a canceled backing read returns.
		// Its source pin outlives that read without blocking other streams.
		go func() { stream.wg.Wait(); _ = artifact.Close() }()
	}()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
	meta, err := jsonFrame(MetaOp, 0, artifact.Metadata)
	if err != nil || WriteFrame(w, meta) != nil {
		return
	}
	if err = http.NewResponseController(w).Flush(); err != nil {
		return
	}
	if !registration.HaveLayout && artifact.Metadata.Size != 0 {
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
			b := make([]byte, 10, 10+MaxRuns*9)
			binary.BigEndian.PutUint64(b[:8], start)
			var count uint16
			for count < MaxRuns && offset < s.artifact.Metadata.Size {
				run, err := carrier.RunAtContext(s.ctx, s.artifact.Source, offset, s.artifact.Metadata.Size-offset)
				if s.ctx.Err() != nil {
					return errorFrame(0, "CANCELLED")
				}
				if err != nil || run == nil || run.Offset() != offset || run.End() <= offset || run.End() > s.artifact.Metadata.Size || run.Kind() > sparse.Data {
					return errorFrame(0, "INTEGRITY")
				}
				var encoded [9]byte
				encoded[0] = byte(run.Kind())
				binary.BigEndian.PutUint64(encoded[1:], run.End()-offset)
				b = append(b, encoded[:]...)
				offset = run.End()
				count++
			}
			binary.BigEndian.PutUint16(b[8:10], count)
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
			if f.ID != 0 || len(f.Payload) != 0 {
				return ErrProtocol
			}
			s.priority.Store(0)
			s.queue.promote(&s.layoutOwner)
		case ReadOp:
			r, err := parseRead(f)
			if err != nil || f.ID <= s.lastID {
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
			s.reads[f.ID] = cancel
			s.mu.Unlock()
			s.wg.Add(1)
			go func() { defer s.wg.Done(); s.read(ctx, f.ID, r) }()
		case CancelOp:
			if f.ID == 0 || len(f.Payload) != 0 {
				return ErrProtocol
			}
			s.mu.Lock()
			cancel := s.reads[f.ID]
			s.mu.Unlock()
			if cancel != nil {
				cancel()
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

func (s *serverStream) read(ctx context.Context, id uint64, r readRequest) {
	w := &work{ctx: ctx, owner: s, priority: r.priority, bytes: uint64(r.length), run: func() Frame {
		if r.length == 0 || r.length > MaxRead || r.offset >= s.artifact.Metadata.Size || uint64(r.length) > s.artifact.Metadata.Size-r.offset {
			return errorFrame(id, "RANGE")
		}
		run, err := carrier.RunAtContext(ctx, s.artifact.Source, r.offset, uint64(r.length))
		if ctx.Err() != nil {
			return errorFrame(id, "CANCELLED")
		}
		if err != nil || run == nil {
			return errorFrame(id, "IO")
		}
		if run.Offset() != r.offset || run.End() != r.offset+uint64(r.length) || run.Kind() != sparse.Data {
			return errorFrame(id, "RANGE")
		}
		data := make([]byte, 8+int(r.length))
		binary.BigEndian.PutUint64(data[:8], r.offset)
		n, err := run.ReadAt(ctx, data[8:], 0)
		if ctx.Err() != nil {
			return errorFrame(id, "CANCELLED")
		}
		if err != nil || n != int(r.length) {
			return errorFrame(id, "IO")
		}
		return Frame{Op: DataOp, ID: id, Payload: data}
	}}
	f := <-s.queue.submit(w)
	f.ID = id
	s.send(f, func() {
		s.mu.Lock()
		cancel := s.reads[id]
		delete(s.reads, id)
		s.mu.Unlock()
		if cancel != nil {
			cancel()
		}
	})
}
