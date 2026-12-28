package sandbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"

	yamux "github.com/libp2p/go-yamux/v5"
)

// sentryForwards belongs to one startLinks lifetime. Only --connect uses it.
// Guest management, restore, exec and primary stdio still dial independently.
type sentryForwards struct {
	ctx     context.Context
	start   func(context.Context, string) (*sentryRelay, error)
	gate    chan struct{}
	legacy  bool
	session *yamux.Session
	done    chan struct{}
}

func (s *sentryProcess) forwardDial(fallback func(time.Duration) (net.Conn, error)) func(time.Duration) (net.Conn, error) {
	return func(timeout time.Duration) (net.Conn, error) {
		s.linkMu.Lock()
		f := s.forwards
		s.linkMu.Unlock()
		if f == nil {
			return nil, net.ErrClosed
		}
		ctx, cancel := context.WithTimeout(f.ctx, timeout)
		defer cancel()
		sess, err := f.get(ctx)
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end, _ := ctx.Deadline()
		if sess == nil {
			return fallback(time.Until(end))
		}
		// Never replay a failed stream. Only subsequent clients can reconnect.
		c, err := sess.OpenStream(ctx)
		if err != nil {
			return nil, err
		}
		if err := c.SetDeadline(end); err != nil {
			c.Close()
			return nil, err
		}
		return c, nil
	}
}

// Serialize startup and reaping, not stream I/O. A legacy bundle rejects
// --forward and exits before emitting a marker or reading any request.
func (f *sentryForwards) get(dial context.Context) (*yamux.Session, error) {
	select {
	case f.gate <- struct{}{}:
		defer func() { <-f.gate }()
	case <-dial.Done():
		return nil, dial.Err()
	}
	if err := dial.Err(); err != nil {
		return nil, err
	}
	if err := f.ctx.Err(); err != nil {
		return nil, err
	}
	if f.legacy {
		return nil, nil
	}
	if f.session != nil {
		if !f.session.IsClosed() {
			return f.session, nil
		}
		select {
		case <-f.done:
		case <-dial.Done():
			return nil, dial.Err()
		}
		if err := dial.Err(); err != nil {
			return nil, err
		}
	}
	ctx, cancel := context.WithCancel(f.ctx)
	r, err := f.start(ctx, "forward")
	if err != nil {
		cancel()
		return nil, err
	}
	owned := false
	defer func() {
		if !owned {
			cancel()
			r.in.Close()
			r.out.Close()
			r.cmd.Wait()
		}
	}()
	reader, rok := r.out.(*os.File)
	writer, wok := r.in.(*os.File)
	if !rok || !wok {
		return nil, errors.New("gvisor: forward relay requires OS pipes")
	}
	p := &forwardPipes{reader, writer}
	const marker = "KFORWARD/1\n"
	var hello [len(marker)]byte
	end, _ := dial.Deadline()
	if err := p.SetReadDeadline(end); err != nil {
		return nil, err
	}
	wake := context.AfterFunc(f.ctx, func() { reader.Close() })
	_, err = io.ReadFull(p, hello[:])
	wake()
	if err != nil {
		if errors.Is(err, io.EOF) && f.ctx.Err() == nil && f.session == nil {
			f.legacy = true
			return nil, nil
		}
		return nil, fmt.Errorf("gvisor: forward relay greeting: %w", err)
	}
	if string(hello[:]) != marker {
		return nil, errors.New("gvisor: invalid forward relay greeting")
	}
	if err := p.SetReadDeadline(time.Time{}); err != nil {
		return nil, err
	}
	cfg := yamux.DefaultConfig()
	cfg.EnableKeepAlive = false
	cfg.LogOutput = io.Discard
	cfg.WriteCoalesceDelay = 0
	cfg.MaxStreamWindowSize = cfg.InitialStreamWindowSize
	cfg.MaxIncomingStreams = 0
	session, err := yamux.Client(p, cfg, nil)
	if err != nil {
		return nil, err
	}
	done := make(chan struct{})
	owned = true
	f.done, f.session = done, session
	go func() {
		defer close(done)
		select {
		case <-ctx.Done():
		case <-session.CloseChan():
		}
		cancel()
		session.Close()
		r.cmd.Wait()
	}()
	return session, nil
}

// stopLinks cancels ctx before this barrier. Do not checkpoint a relay
// or its stdio pipes, even when it has no open streams.
func (f *sentryForwards) wait() {
	<-f.ctx.Done()
	f.gate <- struct{}{}
	defer func() { <-f.gate }()
	if f.done != nil {
		<-f.done
	}
}

type forwardPipes struct{ r, w *os.File }

func (p *forwardPipes) Read(b []byte) (int, error)         { return p.r.Read(b) }
func (p *forwardPipes) Write(b []byte) (int, error)        { return p.w.Write(b) }
func (p *forwardPipes) Close() error                       { return errors.Join(p.w.Close(), p.r.Close()) }
func (p *forwardPipes) LocalAddr() net.Addr                { return &net.UnixAddr{Net: "pipe", Name: "host"} }
func (p *forwardPipes) RemoteAddr() net.Addr               { return &net.UnixAddr{Net: "pipe", Name: "guest"} }
func (p *forwardPipes) SetReadDeadline(d time.Time) error  { return p.r.SetReadDeadline(d) }
func (p *forwardPipes) SetWriteDeadline(d time.Time) error { return p.w.SetWriteDeadline(d) }
func (p *forwardPipes) SetDeadline(d time.Time) error {
	return errors.Join(p.SetReadDeadline(d), p.SetWriteDeadline(d))
}
