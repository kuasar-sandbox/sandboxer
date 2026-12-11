package guestlink

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/mux"
	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
	"github.com/kuasar-sandbox/sandboxer/pkg/stdio"
)

// fakeMUXConn is a minimal io.ReadWriteCloser for MUXLink tests: Read
// blocks until Close, Write is a sink, Close is observable and idempotent.
type fakeMUXConn struct {
	mu     sync.Mutex
	closed bool
	block  chan struct{}
}

func newFakeMUXConn() *fakeMUXConn { return &fakeMUXConn{block: make(chan struct{})} }

func (c *fakeMUXConn) Read([]byte) (int, error) {
	<-c.block
	return 0, io.EOF
}
func (c *fakeMUXConn) Write(p []byte) (int, error) { return len(p), nil }
func (c *fakeMUXConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.closed = true
		close(c.block)
	}
	return nil
}
func (c *fakeMUXConn) wasClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func TestMUXLink_TeardownClosesAndCleansOnce(t *testing.T) {
	var link MUXLink
	link.Teardown() // empty link: no-op, must not panic

	fc := newFakeMUXConn()
	sess := mux.NewSession(fc, mux.StreamSet{}, mux.Options{})
	var cleanups int32
	link.Set(sess, func() { atomic.AddInt32(&cleanups, 1) })

	link.Teardown()
	if !fc.wasClosed() {
		t.Fatal("Teardown did not close the session conn")
	}
	if n := atomic.LoadInt32(&cleanups); n != 1 {
		t.Fatalf("cleanup called %d times, want 1", n)
	}
	link.Teardown() // idempotent
	if n := atomic.LoadInt32(&cleanups); n != 1 {
		t.Fatalf("cleanup called %d times after second Teardown, want 1", n)
	}
	select {
	case <-sess.Done():
	case <-time.After(time.Second):
		t.Fatal("session read loop did not exit after Teardown")
	}
}

func TestMUXLink_SetReplacesWithoutCleanup(t *testing.T) {
	var link MUXLink
	fcA, fcB := newFakeMUXConn(), newFakeMUXConn()
	sessA := mux.NewSession(fcA, mux.StreamSet{}, mux.Options{})
	sessB := mux.NewSession(fcB, mux.StreamSet{}, mux.Options{})
	var a, b int32
	link.Set(sessA, func() { atomic.AddInt32(&a, 1) })
	link.Set(sessB, func() { atomic.AddInt32(&b, 1) }) // replaces A; A's cleanup NOT run

	link.Teardown()
	if atomic.LoadInt32(&a) != 0 {
		t.Fatalf("replaced session's cleanup ran %d times, want 0", a)
	}
	if atomic.LoadInt32(&b) != 1 {
		t.Fatalf("current session's cleanup ran %d times, want 1", b)
	}
	if fcA.wasClosed() {
		t.Fatal("replaced session conn was closed by Teardown (should be the caller's job)")
	}
	if !fcB.wasClosed() {
		t.Fatal("current session conn not closed by Teardown")
	}
	// Clean up the leaked sessA read loop for the race detector.
	_ = sessA.Close()
}

func TestMUXLinkReattachRetriesAmbiguousAckUntilRecovered(t *testing.T) {
	base := filepath.Join(t.TempDir(), "vsock.sock")
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	input := make(chan string, 1)
	var requests atomic.Uint32
	proxy := newFakeCHProxy(t, base, func(conn net.Conn) {
		request, err := proto.ReadMessage(conn)
		if err != nil {
			return
		}
		attempt := requests.Add(1)
		if request.Epoch != attempt {
			t.Errorf("attach epoch = %d, want attempt %d", request.Epoch, attempt)
		}
		if request.Type != proto.TypeAttach {
			t.Errorf("request type = %q", request.Type)
			return
		}
		if attempt <= 3 {
			return // guest consumed attach but the ACK connection closed.
		}
		_ = proto.WriteMessage(conn, &proto.Message{
			Type: proto.TypeAttachAck, Epoch: request.Epoch, Stdio: &proto.StdioSpec{Stdin: true},
		})
		sess := mux.NewSession(conn, mux.PipeStreams(true, false, false), mux.Options{})
		defer sess.Close()
		var b [1]byte
		n, _ := io.ReadFull(sess.Stream(mux.StreamStdin), b[:])
		input <- string(b[:n])
	})
	defer proxy.close()

	var link MUXLink
	defer link.Teardown()
	mode := stdio.Mode{Stdin: stdio.Stream{Kind: stdio.StreamFile, Path: fmt.Sprintf("/proc/self/fd/%d", r.Fd())}}
	if err := link.Reattach(t.Context(), &HostClient{BasePath: base, Logf: t.Logf}, mode); err != nil {
		t.Fatal(err)
	}
	// Reattach has canceled its handshake context. The live MUX must
	// still deliver input for the lifetime of the caller.
	if _, err := w.WriteString("x"); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-input:
		if got != "x" {
			t.Fatalf("stdin after reattach = %q, want x", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stdin not delivered after reattach")
	}
	if got := requests.Load(); got != 4 {
		t.Fatalf("attach requests = %d, want 4", got)
	}
}

func TestMUXLinkReattachStopsDuringBackoff(t *testing.T) {
	base := filepath.Join(t.TempDir(), "vsock.sock")
	var requests atomic.Uint32
	proxy := newFakeCHProxy(t, base, func(conn net.Conn) {
		if _, err := proto.ReadMessage(conn); err == nil {
			requests.Add(1)
		}
	})
	defer proxy.close()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := &HostClient{BasePath: base, Logf: func(string, ...any) { cancel() }}
	var link MUXLink
	err := link.Reattach(ctx, client, stdio.Mode{})
	if !errors.Is(err, context.Canceled) || !errors.Is(err, io.EOF) || requests.Load() != 1 {
		t.Fatalf("requests = %d, error = %v, want one lost ACK and cancellation", requests.Load(), err)
	}
}

func TestMUXLinkReattachBoundsHandshake(t *testing.T) {
	base := filepath.Join(t.TempDir(), "vsock.sock")
	received := make(chan struct{}, 1)
	proxy := newFakeCHProxy(t, base, func(conn net.Conn) {
		if _, err := proto.ReadMessage(conn); err == nil {
			received <- struct{}{}
			_, _ = io.Copy(io.Discard, conn) // Never acknowledge.
		}
	})
	defer proxy.close()

	var link MUXLink
	start := time.Now()
	err := link.reattach(t.Context(), &HostClient{BasePath: base}, stdio.Mode{}, 250*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) >= proto.DeadlineAttach {
		t.Fatalf("recovery deadline did not interrupt the handshake: %v after %s", err, time.Since(start))
	}
	select {
	case <-received:
	default:
		t.Fatal("no attach received")
	}
}

func TestMUXLinkReattachGuestReplies(t *testing.T) {
	for _, tc := range []struct {
		name         string
		reply        string
		wantAttempts uint32
		recover      bool
	}{
		{"transient thaw failure", proto.TypeError, 2, true},
		{"persistent guest error", proto.TypeError, 2, false},
		{"wrong reply", proto.TypeRestoreAck, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := filepath.Join(t.TempDir(), "vsock.sock")
			var requests atomic.Uint32
			proxy := newFakeCHProxy(t, base, func(conn net.Conn) {
				req, err := proto.ReadMessage(conn)
				if err != nil {
					return
				}
				if requests.Add(1) == 2 && tc.recover {
					_ = proto.WriteMessage(conn, &proto.Message{Type: proto.TypeAttachAck, Epoch: req.Epoch, Stdio: &proto.StdioSpec{}})
					return
				}
				_ = proto.WriteMessage(conn, &proto.Message{Type: tc.reply, Msg: "attach thaw: read-only file system"})
			})
			defer proxy.close()
			var link MUXLink
			defer link.Teardown()
			err := link.Reattach(t.Context(), &HostClient{BasePath: base}, stdio.Mode{})
			if (err == nil) != tc.recover || requests.Load() != tc.wantAttempts {
				t.Fatalf("requests = %d, error = %v, want %d attempts and recovery = %v", requests.Load(), err, tc.wantAttempts, tc.recover)
			}
		})
	}
}
