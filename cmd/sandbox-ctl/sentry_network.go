package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

// Each target gets a private socketpair. The port owner handles generation
// checks and reconciliation. No network address or bearer token is exchanged.
type sentryPort struct{ *net.UnixConn }

func newSentryPort(fd int) (*sentryPort, error) {
	if fd < 3 {
		return nil, errors.New("expected an inherited Unix stream socket on fd >= 3")
	}
	if _, err := unix.FcntlInt(uintptr(fd), unix.F_SETFD, unix.FD_CLOEXEC); err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), "sentry-network")
	defer f.Close()
	kind, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_TYPE)
	if err != nil || kind != unix.SOCK_STREAM {
		return nil, errors.New("expected a Unix stream socket")
	}
	peer, err := unix.Getpeername(fd)
	if _, ok := peer.(*unix.SockaddrUnix); err != nil || !ok {
		return nil, errors.New("expected a connected Unix stream socket")
	}
	c, err := net.FileConn(f)
	if err != nil {
		return nil, err
	}
	u, ok := c.(*net.UnixConn)
	if !ok {
		c.Close()
		return nil, errors.New("expected Unix connection")
	}
	return &sentryPort{u}, nil
}

func (p *sentryPort) activate(ctx context.Context) error {
	defer p.Close()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = p.Close() })
	defer stop()
	if _, err := io.WriteString(p, "network_ready\n"); err != nil {
		return fmt.Errorf("notify port owner: %w", err)
	}
	var reply [3]byte
	if _, err := io.ReadFull(p, reply[:]); err != nil {
		return fmt.Errorf("wait for port activation: %w", err)
	}
	if string(reply[:]) != "ok\n" {
		return errors.New("port activation rejected")
	}
	return ctx.Err()
}
