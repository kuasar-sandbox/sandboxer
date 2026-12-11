package ctl

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"
)

// Server runs the ctl.sock listener inside a sandbox-ctl run process.
// It dispatches snapshot_request (one-shot JSON) and exec_request
// (handshake then a long-lived stdio-MUX pipe) to the configured
// handlers. Each accepted connection is serviced in its own goroutine,
// so concurrent snapshot/exec requests don't block each other.
type Server struct {
	// ShutdownHandler validates only. Begin/Wait run after response detachment.
	ShutdownHandler         func(ShutdownRequest) (ShutdownOperation, error)
	CaptureStateHandler     func(context.Context, CaptureStateQuery) (CaptureState, error)
	DiskBindHandler         func(BindDiskRequest) error
	DiskListHandler         func() (DiskStateReport, error)
	Path                    string
	CheckpointListHandler   func(Request) ([]DiffCheckpointRef, error)
	CheckpointDeleteHandler func(Request) error

	// SnapshotHandler services a snapshot_request: it returns the
	// response and the server writes it back, then closes the conn.
	// SnapshotAdmissionHandler performs cancellable waiting before capture
	// starts. Once admitted, SnapshotHandler still finishes on disconnect.
	SnapshotAdmissionHandler func(context.Context, Request) error
	// SnapshotRejected runs after a definitive admission failure, including
	// cancellation at the pre-dispatch boundary, before replying to the client.
	SnapshotRejected     func(Request)
	SnapshotHandler      func(req Request) (Response, error)
	ExportHandler        func(req Request) (Response, error)
	UsageHandler         func(req Request) (Response, error)
	ResourceStatsHandler func(req Request) (Response, error)

	// ExecHandler services an exec_request. It takes ownership of conn
	// (including its lifetime): it writes the ctl exec_ack / error
	// response itself, then pipes the stdio MUX, then closes conn. nil
	// → exec_request is rejected.
	ExecHandler func(conn net.Conn, req Request)

	Logf func(string, ...any)

	connsMu  sync.Mutex
	conns    map[net.Conn]struct{}
	connDone map[net.Conn]func()
	connsWG  sync.WaitGroup
	// Detached capture/shutdown replies no longer own runtime resources, but an
	// executable must still join their complete framed writes before exiting.
	responsesWG   sync.WaitGroup
	responsesDone chan struct{}
	listener      *net.UnixListener
	stopOnce      sync.Once
	stopped       chan struct{}
}

// Listen binds the UDS.
func (s *Server) Listen() error {
	if s.ShutdownHandler == nil && s.CaptureStateHandler == nil && s.SnapshotHandler == nil && s.ExportHandler == nil && s.UsageHandler == nil && s.ResourceStatsHandler == nil && s.ExecHandler == nil && s.DiskBindHandler == nil && s.DiskListHandler == nil && s.CheckpointListHandler == nil && s.CheckpointDeleteHandler == nil {
		return errors.New("ctl: Server has no handlers")
	}
	if s.Logf == nil {
		s.Logf = func(string, ...any) {}
	}
	s.stopped = make(chan struct{})
	s.conns = make(map[net.Conn]struct{})
	s.connDone = make(map[net.Conn]func())
	s.responsesDone = make(chan struct{})
	_ = os.Remove(s.Path)
	addr, err := net.ResolveUnixAddr("unix", s.Path)
	if err != nil {
		return fmt.Errorf("ctl.sock resolve: %w", err)
	}
	l, err := net.ListenUnix("unix", addr)
	if err != nil {
		return fmt.Errorf("ctl.sock listen: %w", err)
	}
	s.listener = l
	return nil
}

// Serve accepts connections until ctx cancels or Stop is called.
func (s *Server) Serve(ctx context.Context) error {
	if s.listener == nil {
		return errors.New("ctl: Listen not called")
	}
	// No new handler can be registered after the accept loop returns. Joining
	// here synchronously would deadlock a BeforeWrite awaiting runtime exit.
	defer func() {
		go func() {
			s.responsesWG.Wait()
			close(s.responsesDone)
		}()
	}()
	go func() {
		<-ctx.Done()
		s.Stop()
	}()
	for {
		conn, err := s.listener.AcceptUnix()
		if err != nil {
			select {
			case <-s.stopped:
				s.connsWG.Wait()
				return nil
			default:
				return fmt.Errorf("ctl.sock accept: %w", err)
			}
		}
		s.connsMu.Lock()
		select {
		case <-s.stopped:
			s.connsMu.Unlock()
			conn.Close()
			continue
		default:
		}
		s.conns[conn] = struct{}{}
		s.connsWG.Add(1)
		s.responsesWG.Add(1)
		done := sync.OnceFunc(func() {
			s.connsMu.Lock()
			delete(s.conns, conn)
			delete(s.connDone, conn)
			s.connsMu.Unlock()
			s.connsWG.Done()
		})
		s.connDone[conn] = done
		s.connsMu.Unlock()
		go func() {
			defer s.responsesWG.Done()
			defer done()
			s.handle(conn)
		}()
	}
}

// ResponsesDone closes after Serve has stopped accepting and every accepted
// handler has finished, including detached capture/shutdown responses. It is available
// after Listen. Runtime cleanup must not wait for it: a capture response can be
// waiting for that cleanup. Executable shutdown joins it after retirement.
func (s *Server) ResponsesDone() <-chan struct{} { return s.responsesDone }

// Stop closes the listener and removes the socket file.
func (s *Server) Stop() {
	s.stopOnce.Do(func() {
		close(s.stopped)
		s.connsMu.Lock()
		for conn := range s.conns {
			_ = conn.Close()
		}
		s.connsMu.Unlock()
		if s.listener != nil {
			_ = s.listener.Close()
		}
		_ = os.Remove(s.Path)
	})
}

func (s *Server) handle(conn *net.UnixConn) {
	var req Request
	if err := ReadMessage(conn, &req); err != nil {
		s.Logf("ctl.sock: read: %v", err)
		_ = WriteMessage(conn, Response{Type: TypeError, Msg: err.Error()})
		_ = conn.Close()
		return
	}

	if (req.Type == TypeCheckpointSnapshotRequest || req.Type == TypeCheckpointExportRequest) && req.CheckpointID == "" {
		_ = WriteMessage(conn, Response{Type: TypeError, Msg: "checkpoint capture requires a nonempty ID"})
		_ = conn.Close()
		return
	}
	switch req.Type {
	case TypeShutdownRequest:
		s.serveShutdown(conn, req)
		return
	case TypeCaptureStateRequest:
		s.serveCaptureState(conn, req)
		return
	case TypeDiskBind, TypeDiskList:
		defer conn.Close()
		if err := s.serveDisk(conn, req); err != nil {
			_ = WriteMessage(conn, diskWireError(err))
		}
		return
	case TypeCheckpointListRequest:
		defer conn.Close()
		if s.CheckpointListHandler == nil {
			_ = WriteMessage(conn, Response{Type: TypeError, Code: CheckpointUnsupportedCode, Msg: CheckpointUnsupportedCode})
			return
		}
		refs, err := s.CheckpointListHandler(req)
		if err != nil {
			code := ""
			if errors.Is(err, ErrCheckpointUnsupported) {
				code = CheckpointUnsupportedCode
			}
			_ = WriteMessage(conn, Response{Type: TypeError, Code: code, Msg: err.Error()})
			return
		}
		if err := WriteCheckpointList(conn, refs); err != nil {
			s.Logf("checkpoint list: %v", err)
		}
		return
	case TypeCheckpointDeleteRequest, TypeCheckpointDeleteStreamRequest:
		defer conn.Close()
		if s.CheckpointDeleteHandler == nil {
			_ = WriteMessage(conn, Response{Type: TypeError, Code: CheckpointUnsupportedCode, Msg: CheckpointUnsupportedCode})
			return
		}
		if req.Type == TypeCheckpointDeleteStreamRequest {
			if req.BodyBytes <= 0 {
				_ = WriteMessage(conn, Response{Type: TypeError, Msg: "checkpoint delete: invalid input size"})
				return
			}
			if err := WriteMessage(conn, Response{Type: TypeCheckpointDeleteReady}); err != nil {
				return
			}
			complete, err := readCheckpointDeleteRequest(conn, req.BodyBytes)
			if err != nil {
				_ = WriteMessage(conn, Response{Type: TypeError, Msg: err.Error()})
				return
			}
			req = complete
		}
		if err := s.CheckpointDeleteHandler(req); err != nil {
			code := ""
			if errors.Is(err, ErrCheckpointUnsupported) {
				code = CheckpointUnsupportedCode
			}
			_ = WriteMessage(conn, Response{Type: TypeError, Code: code, Msg: err.Error()})
			return
		}
		_ = WriteMessage(conn, Response{Type: TypeCheckpointDeleteDone})
		return
	case TypeResourceStatsRequest:
		defer conn.Close()
		if s.ResourceStatsHandler == nil {
			_ = WriteMessage(conn, Response{Type: TypeError, Msg: "resource stats unavailable"})
			return
		}
		resp, err := s.ResourceStatsHandler(req)
		if err != nil {
			_ = WriteMessage(conn, Response{Type: TypeError, Msg: err.Error()})
			return
		}
		resp.Type = TypeResourceStatsResponse
		if err := WriteMessage(conn, resp); err != nil {
			s.Logf("ctl.sock resource stats response: %v", err)
		}
		return
	case TypeUsageRequest:
		defer conn.Close()
		if s.UsageHandler == nil {
			_ = WriteMessage(conn, Response{Type: TypeError, Msg: "usage unavailable"})
			return
		}
		resp, err := s.UsageHandler(req)
		if err != nil {
			_ = WriteMessage(conn, Response{Type: TypeError, Msg: err.Error()})
			return
		}
		resp.Type = TypeUsageResponse
		if err := WriteUsageResponse(conn, resp); err != nil {
			s.Logf("ctl.sock usage response: %v", err)
		}
		return
	case TypeExecRequest:
		if s.ExecHandler == nil {
			_ = WriteMessage(conn, Response{Type: TypeError, Msg: "exec not supported"})
			_ = conn.Close()
			return
		}
		// ExecHandler owns conn (writes its own response, pipes the MUX,
		// closes conn) — it is long-lived, so it must NOT be closed here.
		s.ExecHandler(conn, req)
		return

	case TypeSnapshotRequest, TypeCheckpointSnapshotRequest:
		defer conn.Close()
		if s.SnapshotHandler == nil {
			code := ""
			if req.Type == TypeCheckpointSnapshotRequest {
				code = CheckpointUnsupportedCode
			}
			_ = WriteMessage(conn, Response{Type: TypeError, Code: code, Msg: "snapshot not supported"})
			return
		}
		if err := s.admitSnapshot(conn, req); err != nil {
			if s.SnapshotRejected != nil {
				s.SnapshotRejected(req)
			}
			if req.HostRetirement != nil {
				err = errors.Join(ErrCaptureRejected, err)
			}
			_ = WriteMessage(conn, Response{Type: TypeError, Code: captureErrorCode(err), Msg: err.Error()})
			return
		}
		resp, err := s.SnapshotHandler(req)
		if err != nil {
			// A post-commit cleanup error still owns terminal teardown.
			resp = resp.captureFailure(err)
		} else {
			resp.Type = TypeSnapshotDone
		}
		if resp.BeforeWrite != nil {
			s.detachResponse(conn)
		}
		if writeErr := writeCaptureResponse(conn, resp); writeErr != nil {
			s.Logf("ctl.sock: write resp: %v", writeErr)
		}
		return

	case TypeExportRequest, TypeCheckpointExportRequest, TypeExportReportRequest:
		defer conn.Close()
		if req.Type == TypeExportReportRequest && (!req.Upload || req.OutDir != "" || req.CheckpointID != "") {
			_ = WriteMessage(conn, Response{Type: TypeError, Msg: "export report requires upload without a local checkpoint"})
			return
		}
		if s.ExportHandler == nil {
			code := ""
			if req.Type == TypeCheckpointExportRequest {
				code = CheckpointUnsupportedCode
			}
			_ = WriteMessage(conn, Response{Type: TypeError, Code: code, Msg: "export not supported"})
			return
		}
		resp, err := s.ExportHandler(req)
		if err != nil {
			// A post-commit cleanup error still owns terminal teardown.
			resp = resp.captureFailure(err)
		} else {
			resp.Type = TypeExportDone
		}
		writeResponse := func(w io.Writer, r Response) error { return WriteMessage(w, r) }
		if req.Type == TypeExportReportRequest {
			writeResponse = WriteExportReportResponse
		}
		if writeErr := writeCaptureResponseWith(conn, resp, writeResponse); writeErr != nil {
			s.Logf("ctl.sock: write export resp: %v", writeErr)
		}
		return

	default:
		_ = WriteMessage(conn, Response{Type: TypeError, Msg: "unknown type: " + req.Type})
		_ = conn.Close()
		return
	}
}

// Limit only the final destroy-mode response write, never the capture itself.
// A client that stops reading must not retain a committed, paused VM forever.
const captureResponseWriteTimeout = 5 * time.Second

func (r Response) captureFailure(err error) Response {
	resp := Response{Type: TypeError, Code: captureErrorCode(err), Msg: err.Error(), AfterWrite: r.AfterWrite, BeforeWrite: r.BeforeWrite}
	// A callback can wrap ErrCheckpointUnsupported even after quiesce or
	// commit. Exit 78 is reserved for a definitive pre-dispatch rejection.
	if r.NoCheckpointFallback || r.BeforeWrite != nil || r.AfterWrite != nil {
		if errors.Is(CaptureError(resp), ErrCheckpointUnsupported) {
			resp.Code = ""
			resp.Msg = "capture failed after dispatch: " + resp.Msg
		}
	}
	return resp
}

func writeCaptureResponse(conn net.Conn, resp Response) error {
	return writeCaptureResponseWith(conn, resp, func(w io.Writer, r Response) error { return WriteMessage(w, r) })
}

func writeCaptureResponseWith(conn net.Conn, resp Response, write func(io.Writer, Response) error) error {
	if resp.BeforeWrite != nil {
		if err := resp.BeforeWrite(); err != nil {
			// Retirement is already committed. Never expose a callback's
			// error as an old server's unrecognized capture request.
			resp.Type = TypeError
			resp.Code = ""
			resp.Msg = resp.captureFailure(err).Msg
		}
		if err := conn.SetWriteDeadline(time.Now().Add(captureResponseWriteTimeout)); err != nil {
			return err
		}
	}
	if resp.AfterWrite != nil {
		defer resp.AfterWrite()
		if err := conn.SetWriteDeadline(time.Now().Add(captureResponseWriteTimeout)); err != nil {
			return err
		}
	}
	return write(conn, resp)
}

func (s *Server) detachResponse(conn net.Conn) {
	s.connsMu.Lock()
	done := s.connDone[conn]
	s.connsMu.Unlock()
	if done != nil {
		done()
	}
}
