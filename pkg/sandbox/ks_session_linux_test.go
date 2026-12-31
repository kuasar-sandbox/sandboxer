// Copyright 2026 The Kuasar Sandbox Authors.
// SPDX-License-Identifier: Apache-2.0
package sandbox

import (
	"context"
	"net"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func sessionPair(t *testing.T) (*sentryProcess, *net.UnixConn) {
	c, remote, err := launcherSocketPair()
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	peer, err := net.FileConn(remote)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(); peer.Close() })
	return &sentryProcess{session: c}, peer.(*net.UnixConn)
}

func TestSentryLaunchHandshake(t *testing.T) {
	for _, test := range []struct{ wire, want string }{
		{"ready/1", ""}, {"ready/2", "incompatible launcher"}, {"error/1 network identity mismatch", "network identity mismatch"},
	} {
		s, peer := sessionPair(t)
		if _, err := peer.Write([]byte(test.wire)); err != nil {
			t.Fatal(err)
		}
		peer.Close()
		err := s.waitRunning(t.Context())
		if test.want == "" && err != nil || test.want != "" && (err == nil || !strings.Contains(err.Error(), test.want)) {
			t.Fatalf("%q: %v", test.wire, err)
		}
	}
}

func TestSentryLaunchLostPeer(t *testing.T) {
	s, peer := sessionPair(t)
	peer.Close()
	if err := s.destroy(); err == nil {
		t.Fatal("missing peer acknowledged deletion")
	}
	if err := s.destroy(); err == nil {
		t.Fatal("repeated delete lost error")
	}
}

func TestSentryLaunchLostReply(t *testing.T) {
	s, peer := sessionPair(t)
	reply, err := s.call(nil, "delete", "--force")
	if err != nil {
		t.Fatal(err)
	}
	peer.Close()
	reply.SetReadDeadline(time.Now().Add(time.Second))
	if readReply(reply) == nil {
		t.Fatal("accepted missing delete reply")
	}
}

func TestSentryLaunchCancellation(t *testing.T) {
	s, _ := sessionPair(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	start := time.Now()
	if err := s.waitRunning(ctx); err == nil || time.Since(start) > time.Second {
		t.Fatalf("wait did not cancel: %v", err)
	}
}

func TestSentryLaunchDescriptorOrder(t *testing.T) {
	s := &sentryProcess{binary: "sandbox-ctl", boot: []byte("boot")}
	cmd := &exec.Cmd{
		Args:       []string{"sandbox-ctl", "restore", "--kuasar-tap-fd=6", "id"},
		ExtraFiles: make([]*os.File, 4),
	}
	remote, err := s.attach(cmd)
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	defer s.session.Close()
	want := []string{"sandbox-ctl", "gvisor", "7", "restore", "--kuasar-tap-fd=6", "id"}
	if !slices.Equal(cmd.Args, want) || len(cmd.ExtraFiles) != 5 || cmd.ExtraFiles[4] != remote {
		t.Fatalf("changed inherited descriptors: %q, %v", cmd.Args, cmd.ExtraFiles)
	}
	b := make([]byte, 16)
	n, err := remote.Read(b)
	if err != nil || string(b[:n]) != "boot" {
		t.Fatalf("boot: %q %v", b[:n], err)
	}
}

func TestSentryLaunchIndependentReplies(t *testing.T) {
	s, peer := sessionPair(t)
	deadline := time.Now().Add(5 * time.Second)
	peer.SetReadDeadline(deadline)
	var replies []*net.UnixConn
	var writers []*os.File
	for _, action := range []string{"exec", "kuasar-mount"} {
		r, err := s.call(nil, action)
		if err != nil {
			t.Fatal(err)
		}
		r.SetReadDeadline(deadline)
		replies = append(replies, r)
		var msg [64]byte
		oob := make([]byte, unix.CmsgSpace(4))
		n, m, flags, _, err := peer.ReadMsgUnix(msg[:], oob)
		if err != nil || string(msg[:n]) != `["`+action+`"]` || flags&(unix.MSG_TRUNC|unix.MSG_CTRUNC) != 0 {
			t.Fatalf("request: %q %v", msg[:n], err)
		}
		messages, err := unix.ParseSocketControlMessage(oob[:m])
		if err != nil || len(messages) != 1 {
			t.Fatalf("reply control: %v %v", messages, err)
		}
		fds, err := unix.ParseUnixRights(&messages[0])
		if err != nil || len(fds) != 1 {
			t.Fatalf("reply FDs: %v %v", fds, err)
		}
		writer := os.NewFile(uintptr(fds[0]), "reply")
		defer writer.Close()
		writers = append(writers, writer)
	}
	if _, err := writers[1].WriteString("ok"); err != nil {
		t.Fatal(err)
	}
	if err := readReply(replies[1]); err != nil {
		t.Fatal(err)
	}
	if _, err := writers[0].WriteString("error relay"); err != nil {
		t.Fatal(err)
	}
	if err := readReply(replies[0]); err == nil || !strings.Contains(err.Error(), "error relay") {
		t.Fatal(err)
	}
}
