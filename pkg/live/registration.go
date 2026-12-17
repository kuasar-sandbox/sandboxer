package live

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
)

type registration struct {
	// Actually waiting for this registration to drain, by priority. Unlike
	// Close and Completed these requests can be withdrawn (session.mu).
	contenders                         [2]int
	session                            *Session
	source                             *Source
	priority                           uint8
	busy                               int  // session.mu; operations waiting for terminal wire responses
	opening, closing, yield, completed bool // session.mu
	ctx                                context.Context
	cancel                             context.CancelFunc
	body                               *io.PipeWriter
	response                           io.ReadCloser
	writeMu                            sync.Mutex
	mu                                 sync.Mutex
	changed                            chan struct{}
	pending                            map[uint64]*pendingRead
	nextID                             uint64
	terminal, releasing                bool
	err                                error
	registered                         chan struct{}
	opened                             chan struct{}
	openErr                            error // session.mu
	promoted                           atomic.Bool
	ranged                             bool
	legacy                             []layoutRun // physical READ boundaries on a legacy peer after a ranged session
}

type pendingRead struct {
	mode    requestMode
	request readRequest
	result  chan readResult
}
type readResult struct {
	data []byte
	err  error
}

type ArtifactError struct{ Code string }

func (e *ArtifactError) Error() string { return "live: artifact " + e.Code }

func newRegistration(s *Session, source *Source, priority uint8) *registration {
	ctx, cancel := context.WithCancel(s.ctx)
	return &registration{session: s, source: source, priority: priority, ctx: ctx, cancel: cancel, changed: make(chan struct{}), pending: map[uint64]*pendingRead{}, registered: make(chan struct{}), opened: make(chan struct{})}
}

func (r *registration) open(ctx context.Context) error {
	reader, writer := io.Pipe()
	r.body = writer
	request, err := http.NewRequestWithContext(r.session.ctx, http.MethodPost, "http://"+Authority+ArtifactPath, reader)
	if err != nil {
		reader.Close()
		writer.Close()
		return err
	}
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set(layoutHeader, rangeLayout)
	// Cancel an individual OPEN through its request body. Cancelling the HTTP
	// request context lets RoundTrip return before HTTP/2 has flushed its reset,
	// so releasing our admission slot then can race a new stream against the
	// peer's old slot. The session context still closes the whole connection.
	stop := context.AfterFunc(ctx, func() { _ = writer.CloseWithError(ctx.Err()) })
	defer stop()
	r.session.mu.Lock()
	verified := r.source.verified
	ranges := r.source.ranges
	haveLayout := verified && (ranges == nil || r.source.negotiated && ranges.complete(r.source.Size()))
	r.session.mu.Unlock()
	f, err := jsonFrame(RegisterOp, 0, Registration{Ref: r.source.ref, Priority: r.priority, HaveLayout: haveLayout})
	if err != nil {
		reader.Close()
		writer.Close()
		return err
	}
	written := make(chan error, 1)
	go func() {
		r.writeMu.Lock()
		err := WriteFrame(writer, f)
		r.writeMu.Unlock()
		close(r.registered)
		written <- err
	}()
	response, err := r.session.conn.RoundTrip(request)
	r.session.mu.Lock()
	r.session.signal()
	r.session.mu.Unlock()
	if err != nil {
		_ = reader.CloseWithError(err)
		_ = writer.CloseWithError(err)
		<-written
		return err
	}
	r.response = response.Body
	if err := <-written; err != nil {
		return err
	}
	if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "application/octet-stream" {
		return fmt.Errorf("live: registration refused (%d)", response.StatusCode)
	}
	f, err = ReadFrame(response.Body)
	if err != nil {
		return err
	}
	meta, err := parseMetadata(f)
	if err != nil {
		return err
	}
	if meta.Ref != r.source.ref {
		return &ArtifactError{Code: "STALE"}
	}
	if verified && meta != r.source.metadata {
		return &ArtifactError{Code: "STALE"}
	}
	if values := response.Header.Values(layoutHeader); len(values) != 0 {
		if len(values) != 1 || values[0] != rangeLayout || !carrier.DiskRole(meta.Role) {
			return ErrProtocol
		}
		r.ranged = true
		if !verified {
			ranges = &layoutCache{}
		}
	}
	if haveLayout && ranges != nil && !r.ranged {
		return ErrProtocol
	}
	var layout []layoutRun
	if !haveLayout && !r.ranged {
		var offset uint64
		for offset < meta.Size {
			f, err = ReadFrame(response.Body)
			if err != nil {
				return err
			}
			var page []layoutRun
			page, offset, err = parseRuns(f, offset, meta.Size)
			if err != nil {
				return err
			}
			if ranges != nil {
				// add coalesces adjacent runs. Old READ validates each physical
				// boundary, so retain a private copy for this registration.
				r.legacy = append(r.legacy, page...)
				if err = ranges.add(page); err != nil {
					return err
				}
			} else {
				layout = append(layout, page...)
			}
		}
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	r.session.mu.Lock()
	r.source.negotiated = r.ranged
	if !verified {
		r.source.ranges = ranges
		r.source.metadata, r.source.layout, r.source.verified = meta, layout, true
	}
	r.session.mu.Unlock()
	go r.pump()
	return nil
}

func (r *registration) promote() {
	if r.priority == 0 || !r.promoted.CompareAndSwap(false, true) {
		return
	}
	go func() {
		select {
		case <-r.registered:
		case <-r.ctx.Done():
			return
		}
		if err := r.send(Frame{Op: PromoteOp}); err != nil {
			r.fail(err)
		}
	}()
}

func (r *registration) signal() { close(r.changed); r.changed = make(chan struct{}) }

func (r *registration) fail(err error) {
	r.mu.Lock()
	if r.terminal {
		r.mu.Unlock()
		return
	}
	r.terminal, r.err = true, err
	if err == nil {
		err = io.EOF
	}
	for id, p := range r.pending {
		p.result <- readResult{err: err}
		delete(r.pending, id)
	}
	r.signal()
	r.mu.Unlock()
	r.cancel()
	if r.body != nil {
		_ = r.body.CloseWithError(err)
	}
	if r.response != nil {
		_ = r.response.Close()
	}
	r.session.mu.Lock()
	delete(r.session.streams, r)
	if r.source.reg == r {
		r.source.reg = nil
	}
	var fatal *ArtifactError
	if errors.Is(err, ErrProtocol) || errors.As(err, &fatal) && (fatal.Code == "STALE" || fatal.Code == "INTEGRITY") {
		r.source.fatal = err
		if c := r.source.ranges; c != nil {
			c.fail(err)
		}
	}
	r.session.signal()
	r.session.mu.Unlock()
}

func (r *registration) send(f Frame) error {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	if err := r.ctx.Err(); err != nil {
		return err
	}
	return WriteFrame(r.body, f)
}

func (r *registration) request(ctx context.Context, request readRequest, mode requestMode, promote <-chan struct{}) ([]byte, error) {
	limit := MaxPending
	if request.priority == 1 {
		limit--
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r.writeMu.Lock()
		r.mu.Lock()
		if r.terminal {
			err := r.err
			if err == nil {
				err = io.EOF
			}
			r.mu.Unlock()
			r.writeMu.Unlock()
			return nil, err
		}
		if len(r.pending) >= limit {
			changed := r.changed
			r.mu.Unlock()
			r.writeMu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-changed:
			case <-promote:
				request.priority, limit, promote = 0, MaxPending, nil
			}
			continue
		}
		if r.nextID == ^uint64(0) {
			r.mu.Unlock()
			r.writeMu.Unlock()
			return nil, fmt.Errorf("live: request ID exhausted")
		}
		r.nextID++
		id := r.nextID
		pending := &pendingRead{mode: mode, request: request, result: make(chan readResult, 1)}
		r.pending[id] = pending
		r.mu.Unlock()
		f := readFrame(id, request)
		if mode != dataOnly {
			f.Op = getRunsOp
			if mode == runsOrData {
				f.Payload = append(f.Payload, 1)
			}
		}
		err := WriteFrame(r.body, f)
		r.writeMu.Unlock()
		if err != nil {
			r.fail(err)
		}
		stop := context.AfterFunc(ctx, func() {
			if err := r.send(Frame{Op: CancelOp, ID: id}); err != nil {
				r.fail(err)
			}
		})
		// Cancellation does not free the wire slot or byte budget until its
		// one terminal response has actually been consumed by the pump.
		var result readResult
		if request.priority == 0 || !r.ranged {
			promote = nil
		}
		select {
		case result = <-pending.result:
		case <-promote:
			// A nonzero ID promotes only the negotiated READ or GET_RUNS
			// joined. Never boost unrelated capture traffic on this stream.
			if err := r.send(Frame{Op: PromoteOp, ID: id}); err != nil {
				r.fail(err)
			}
			result = <-pending.result
		}
		stop()
		return result.data, result.err
	}
}

func (r *registration) release(reason byte) {
	r.mu.Lock()
	if r.terminal {
		r.mu.Unlock()
		return
	}
	if len(r.pending) != 0 {
		r.mu.Unlock()
		r.fail(ErrProtocol)
		return
	}
	r.releasing = true
	r.mu.Unlock()
	if err := r.send(Frame{Op: ReleaseOp, Payload: []byte{reason}}); err != nil {
		r.fail(err)
		return
	}
	if err := r.body.Close(); err != nil {
		r.fail(err)
	}
}

func (r *registration) pump() {
	for {
		f, err := ReadFrame(r.response)
		if err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			r.fail(err)
			return
		}
		if f.Op == ReleasedOp {
			r.mu.Lock()
			valid := r.releasing && len(r.pending) == 0 && f.ID == 0 && len(f.Payload) == 0
			r.mu.Unlock()
			if !valid {
				r.fail(ErrProtocol)
				return
			}
			var b [1]byte
			if n, err := r.response.Read(b[:]); n != 0 || err != io.EOF {
				r.fail(ErrProtocol)
				return
			}
			r.fail(nil)
			return
		}
		if f.Op != RunsOp && f.Op != DataOp && f.Op != ErrorOp {
			r.fail(ErrProtocol)
			return
		}
		var wireErr *ArtifactError
		if f.Op == ErrorOp {
			var e protocolError
			if err := decodeObject(f.Payload, &e, []string{"code"}); err != nil {
				r.fail(err)
				return
			}
			wireErr = &ArtifactError{Code: e.Code}
			if f.ID == 0 {
				if e.Code != "STALE" && e.Code != "INTEGRITY" {
					r.fail(ErrProtocol)
				} else {
					r.fail(wireErr)
				}
				return
			}
			if e.Code != "RANGE" && e.Code != "IO" && e.Code != "CANCELLED" && e.Code != "BUSY" {
				r.fail(ErrProtocol)
				return
			}
		}
		r.mu.Lock()
		pending := r.pending[f.ID]
		if pending == nil || f.Op == RunsOp && pending.mode == dataOnly || f.Op == DataOp && pending.mode == runsOnly {
			r.mu.Unlock()
			r.fail(ErrProtocol)
			return
		}
		if f.Op == DataOp && (len(f.Payload) != 8+int(pending.request.length) || binary.BigEndian.Uint64(f.Payload[:8]) != pending.request.offset) {
			r.mu.Unlock()
			r.fail(ErrProtocol)
			return
		}
		if f.Op == DataOp && pending.mode == runsOrData {
			req := pending.request
			if err := r.source.ranges.add([]layoutRun{{kind: sparse.Data, start: req.offset, end: req.offset + uint64(req.length)}}); err != nil {
				r.mu.Unlock()
				r.fail(err)
				return
			}
		}
		if f.Op == RunsOp {
			req := pending.request
			page, next, err := parseRuns(Frame{Op: RunsOp, Payload: f.Payload}, req.offset, req.offset+uint64(req.length))
			if err == nil && req.priority == 1 {
				r.source.ranges.observe(next-req.offset, uint64(req.length), len(page))
			}
			if err == nil {
				err = r.source.ranges.add(page)
			}
			if err != nil {
				r.mu.Unlock()
				r.fail(err)
				return
			}
		}
		delete(r.pending, f.ID)
		r.signal()
		r.mu.Unlock()
		if wireErr != nil {
			pending.result <- readResult{err: wireErr}
		} else if f.Op == RunsOp {
			pending.result <- readResult{}
		} else {
			pending.result <- readResult{data: f.Payload[8:]}
		}
	}
}
