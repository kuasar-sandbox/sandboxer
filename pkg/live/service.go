package live

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"time"
)

type ServiceOptions struct {
	MaxSessions                                       int
	Timeout, SessionTimeout, InitTimeout, IdleTimeout time.Duration
}

func (o ServiceOptions) Validate() error {
	if o.MaxSessions <= 0 {
		return errors.New("live: max-sessions must be positive")
	}
	if o.Timeout < 0 || o.SessionTimeout < 0 || o.InitTimeout < 0 || o.IdleTimeout < 0 {
		return errors.New("live: service timeouts cannot be negative")
	}
	return nil
}

// Service owns its listener from preparation through shutdown. ListenService
// does not accept connections yet, so the caller can flush its one ready result
// before Serve starts the admission timers. Close is safe on ready failure.
type Service struct {
	server                                 *Server
	listener                               net.Listener
	options                                ServiceOptions
	unixPath                               string
	unixIdentity                           os.FileInfo
	mu                                     sync.Mutex
	changed                                chan struct{}
	handshakes, active                     int
	ever, admissionClosed, closed, started bool
	cancel                                 context.CancelFunc
	wg                                     sync.WaitGroup
	closeOnce                              sync.Once
	closeErr                               error
}

func ListenService(server *Server, endpoint Endpoint, options ServiceOptions) (*Service, error) {
	if server == nil {
		return nil, errors.New("live: server is required")
	}
	if err := options.Validate(); err != nil {
		return nil, err
	}
	if endpoint.Network != "unix" && endpoint.Network != "tcp" {
		return nil, errors.New("live: listener requires UDS or TCP")
	}
	s := &Service{server: server, options: options, changed: make(chan struct{}, 1)}
	if endpoint.Network == "unix" {
		if _, err := os.Lstat(endpoint.Address); !errors.Is(err, os.ErrNotExist) {
			return nil, errors.Join(errors.New("live: listener address already exists or cannot be inspected"), err)
		}
		listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: endpoint.Address, Net: "unix"})
		if err != nil {
			return nil, err
		}
		listener.SetUnlinkOnClose(false)
		s.listener, s.unixPath = listener, endpoint.Address
		s.unixIdentity, err = os.Lstat(s.unixPath)
		if err != nil {
			listener.Close()
			return nil, err
		}
		if err = os.Chmod(s.unixPath, 0600); err != nil {
			s.Close()
			return nil, err
		}
	} else {
		var err error
		s.listener, err = net.Listen("tcp", endpoint.Address)
		if err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *Service) Endpoint() Endpoint {
	return Endpoint{Network: s.listener.Addr().Network(), Address: s.listener.Addr().String()}
}
func (s *Service) notify() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

func (s *Service) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed, s.admissionClosed = true, true
		cancel := s.cancel
		s.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		if err := s.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			s.closeErr = err
		}
		if s.unixPath != "" {
			info, err := os.Lstat(s.unixPath)
			if err == nil && os.SameFile(info, s.unixIdentity) {
				s.closeErr = errors.Join(s.closeErr, os.Remove(s.unixPath))
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				s.closeErr = errors.Join(s.closeErr, err)
			}
		}
	})
	return s.closeErr
}

func serviceTimer(duration time.Duration) (*time.Timer, <-chan time.Time) {
	if duration == 0 {
		return nil, nil
	}
	timer := time.NewTimer(duration)
	return timer, timer.C
}
func stopServiceTimer(timer *time.Timer) {
	if timer != nil {
		timer.Stop()
	}
}

func (s *Service) Serve(ctx context.Context) (retErr error) {
	ctx, cancel := context.WithCancel(ctx)
	s.mu.Lock()
	if s.closed || s.started {
		s.mu.Unlock()
		cancel()
		return errors.New("live: service is closed or already started")
	}
	s.started, s.cancel = true, cancel
	s.mu.Unlock()
	acceptDone := make(chan error, 1)
	go func() {
		for {
			conn, err := s.listener.Accept()
			if err != nil {
				acceptDone <- err
				return
			}
			s.mu.Lock()
			accept := !s.admissionClosed && s.handshakes < 10
			if accept {
				s.handshakes++
				s.wg.Add(1)
			}
			s.mu.Unlock()
			if !accept {
				_ = conn.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
				_ = rejectHandshake(conn, 503, errors.New("live: admission full"))
				conn.Close()
				continue
			}
			go s.connection(ctx, conn)
		}
	}()
	defer func() {
		cancel()
		retErr = errors.Join(retErr, s.Close())
		if acceptDone != nil {
			<-acceptDone
		}
		s.wg.Wait()
	}()
	windowTimer, window := serviceTimer(s.options.Timeout)
	initTimer, init := serviceTimer(s.options.InitTimeout)
	var idleTimer *time.Timer
	var idle <-chan time.Time
	defer func() { stopServiceTimer(windowTimer); stopServiceTimer(initTimer); stopServiceTimer(idleTimer) }()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-acceptDone:
			acceptDone = nil
			if !errors.Is(err, net.ErrClosed) {
				return err
			}
		case <-window:
			window = nil
			s.mu.Lock()
			s.admissionClosed = true
			s.mu.Unlock()
			s.listener.Close()
		case <-init:
			init = nil
			s.mu.Lock()
			ever := s.ever
			s.mu.Unlock()
			if !ever {
				return errors.New("live: init-timeout expired before first authenticated session")
			}
		case <-idle:
			idle = nil
			s.mu.Lock()
			inactive := s.active == 0
			s.mu.Unlock()
			if inactive {
				return nil
			}
		case <-s.changed:
		}
		s.mu.Lock()
		active, pending, ever, closed := s.active, s.handshakes, s.ever, s.admissionClosed
		s.mu.Unlock()
		if closed && active+pending == 0 {
			return nil
		}
		if ever {
			stopServiceTimer(initTimer)
			init = nil
		}
		if active > 0 {
			stopServiceTimer(idleTimer)
			idleTimer, idle = nil, nil
		} else if ever && idleTimer == nil {
			idleTimer, idle = serviceTimer(s.options.IdleTimeout)
		}
	}
}

func (s *Service) connection(ctx context.Context, conn net.Conn) {
	admitted := false
	defer func() {
		conn.Close()
		s.mu.Lock()
		if admitted {
			s.active--
		} else {
			s.handshakes--
		}
		s.mu.Unlock()
		s.notify()
		s.wg.Done()
	}()
	tunnel, err := authenticateServer(ctx, conn, s.server.key, s.server.scope, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.admissionClosed || s.active >= s.options.MaxSessions {
			return false
		}
		s.handshakes--
		s.active++
		s.ever, admitted = true, true
		s.notify()
		return true
	})
	if err != nil {
		return
	}
	if s.options.SessionTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.options.SessionTimeout)
		defer cancel()
	}
	s.server.serveAuthenticated(ctx, tunnel)
}

// ServeConnected takes ownership of an already validated connected socket.
// The session deadline begins after authentication, independently of the fixed
// ten-second handshake deadline. It returns when this one connection ends.
func ServeConnected(ctx context.Context, server *Server, conn net.Conn, sessionTimeout time.Duration) error {
	defer conn.Close()
	if sessionTimeout < 0 {
		return fmt.Errorf("live: negative session timeout")
	}
	tunnel, err := AuthenticateServer(ctx, conn, server.key, server.scope)
	if err != nil {
		return err
	}
	if sessionTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, sessionTimeout)
		defer cancel()
	}
	server.serveAuthenticated(ctx, tunnel)
	return nil
}
