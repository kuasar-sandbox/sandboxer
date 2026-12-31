// Copyright 2026 The Kuasar Sandbox Authors.
// SPDX-License-Identifier: Apache-2.0
package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// Each request transfers a dedicated reply socket as its first descriptor.
// Concurrent responses (including long-lived relay exits) cannot be confused.
func launcherSocketPair() (*net.UnixConn, *os.File, error) {
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_SEQPACKET|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, nil, err
	}
	f := os.NewFile(uintptr(pair[0]), "launcher-local")
	peer := os.NewFile(uintptr(pair[1]), "launcher-remote")
	conn, err := net.FileConn(f)
	f.Close()
	if err != nil {
		peer.Close()
		return nil, nil, err
	}
	return conn.(*net.UnixConn), peer, nil
}

// Append the control descriptor last, after all inherited image and TAP
// descriptors have their final numbers. The parent closes remote after Start.
func (s *sentryProcess) attach(cmd *exec.Cmd) (*os.File, error) {
	conn, remote, err := launcherSocketPair()
	if err != nil {
		return nil, err
	}
	if _, err = conn.Write(s.boot); err != nil {
		conn.Close()
		remote.Close()
		return nil, err
	}
	s.session = conn
	cmd.Args = append([]string{s.binary, "gvisor", fmt.Sprint(len(cmd.ExtraFiles) + 3)}, cmd.Args[1:]...)
	cmd.ExtraFiles = append(cmd.ExtraFiles, remote)
	return remote, nil
}

func (s *sentryProcess) waitRunning(ctx context.Context) error {
	c := s.session
	c.SetReadDeadline(time.Now().Add(30 * time.Second))
	stop := context.AfterFunc(ctx, func() { c.SetReadDeadline(time.Now()) })
	defer stop()
	var a [4096]byte
	n, err := c.Read(a[:])
	if err != nil {
		return fmt.Errorf("launcher ready: %w", err)
	}
	if reason, ok := strings.CutPrefix(string(a[:n]), "error/1 "); ok {
		return fmt.Errorf("launcher rejected boot: %s", reason)
	}
	if string(a[:n]) != "ready/1" {
		return fmt.Errorf("incompatible launcher")
	}
	return nil
}

func (s *sentryProcess) call(files []*os.File, args ...string) (*net.UnixConn, error) {
	if s.session == nil {
		return nil, errors.New("launcher session unavailable")
	}
	c, remote, err := launcherSocketPair()
	if err != nil {
		return nil, err
	}
	defer remote.Close()
	b, err := json.Marshal(args)
	if err != nil {
		c.Close()
		return nil, err
	}
	fds := []int{int(remote.Fd())}
	for _, f := range files {
		fds = append(fds, int(f.Fd()))
	}
	s.sendMu.Lock()
	s.session.SetWriteDeadline(time.Now().Add(time.Second * 4))
	_, _, err = s.session.WriteMsgUnix(b, unix.UnixRights(fds...), nil)
	s.sendMu.Unlock()
	runtime.KeepAlive(files)
	if err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

func readReply(c *net.UnixConn) error {
	defer c.Close()
	var b [4096]byte
	n, err := c.Read(b[:])
	if err != nil {
		return err
	}
	if string(b[:n]) != "ok" {
		return fmt.Errorf("launcher: %s", b[:n])
	}
	return nil
}

func (s *sentryProcess) run(ctx context.Context, files []*os.File, args ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c, err := s.call(files, args...)
	if err != nil {
		return err
	}
	c.SetReadDeadline(time.Now().Add(15 * time.Second))
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	return readReply(c)
}

type relayWaiter struct {
	c       *net.UnixConn
	stop    func() bool
	in, out *os.File
}

func (r *relayWaiter) Wait() error {
	defer r.stop()
	defer r.out.Close()
	defer r.in.Close()
	return readReply(r.c)
}

func (s *sentryProcess) relay(ctx context.Context, side string) (*sentryRelay, error) {
	ri, wi, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer ri.Close()
	ro, wo, err := os.Pipe()
	if err != nil {
		wi.Close()
		return nil, err
	}
	defer wo.Close()
	c, err := s.call([]*os.File{ri, wo}, "exec", "--"+side, s.control)
	if err != nil {
		wi.Close()
		ro.Close()
		return nil, err
	}
	// EOF stops an idle relay. Bound the join and unblock a bridge if the
	// launcher or a pending guest connection has stopped responding.
	stop := context.AfterFunc(ctx, func() {
		wi.Close()
		ro.Close()
		c.SetReadDeadline(time.Now().Add(4 * time.Second))
	})
	return &sentryRelay{&relayWaiter{c, stop, wi, ro}, wi, ro}, nil
}
