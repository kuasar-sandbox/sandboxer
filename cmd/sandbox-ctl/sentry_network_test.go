package main

import (
	"context"
	"io"
	"os"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestSentryPort(t *testing.T) {
	for _, mode := range []string{"ok", "rejected", "eof", "canceled", "truncated"} {
		t.Run(mode, func(t *testing.T) {
			pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
			if err != nil {
				t.Fatal(err)
			}
			peer := os.NewFile(uintptr(pair[0]), "port-owner")
			defer peer.Close()
			p, err := newSentryPort(pair[1])
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- p.activate(ctx) }()
			const event = "network_ready\n"
			buf := make([]byte, len(event))
			if _, err := io.ReadFull(peer, buf); err != nil || string(buf) != event {
				t.Fatalf("event %q: %v", buf, err)
			}
			switch mode {
			case "ok":
				peer.WriteString("o")
				peer.WriteString("k\n")
			case "canceled":
				cancel()
			case "eof":
				peer.Close()
			case "truncated":
				peer.WriteString("ok")
				peer.Close()
			default:
				peer.WriteString("no\n")
			}
			select {
			case err := <-done:
				if (err == nil) != (mode == "ok") {
					t.Fatalf("activation: %v", err)
				}
			case <-time.After(4 * time.Second):
				t.Fatal("activation blocked")
			}
		})
	}
}
func TestSentryPortInput(t *testing.T) {
	if _, err := newSentryPort(2); err == nil {
		t.Fatal("accepted stderr")
	}
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_DGRAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(pair[0])
	if _, err := newSentryPort(pair[1]); err == nil {
		t.Fatal("accepted datagram")
	}
}
