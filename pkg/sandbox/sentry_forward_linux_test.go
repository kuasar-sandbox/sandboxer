package sandbox

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	yamux "github.com/libp2p/go-yamux/v5"
)

// Exercise the real stdio contract, including cancellation and Wait. The
// helper is a child of the test process, never a workload command.
func TestSentryForwardHelper(t *testing.T) {
	mode := os.Getenv("KUASAR_TEST_FORWARD_CHILD")
	if mode == "" {
		return
	}
	switch mode {
	case "legacy":
		os.Exit(1)
	case "wrong":
		io.WriteString(os.Stdout, "KFORWARD/2\n")
		os.Exit(1)
	case "partial":
		io.WriteString(os.Stdout, "KF")
		os.Exit(1)
	case "stall":
		io.Copy(io.Discard, os.Stdin)
		os.Exit(0)
	}
	// Re-open the inherited descriptors with Go's poller for write deadlines.
	r, err := os.Open("/proc/self/fd/0")
	if err != nil {
		os.Exit(2)
	}
	w, err := os.OpenFile("/proc/self/fd/1", os.O_WRONLY, 0)
	if err != nil {
		os.Exit(2)
	}
	io.WriteString(w, "KFORWARD/1\n")
	srv, err := yamux.Server(&forwardPipes{r, w}, nil, nil)
	if err != nil {
		os.Exit(2)
	}
	for {
		stream, err := srv.AcceptStream()
		if err != nil {
			os.Exit(0)
		}
		go func() { defer stream.Close(); io.Copy(stream, stream) }()
	}
}

func testForwardDial(t *testing.T, mode string) (*sentryProcess, *atomic.Int32, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	n := new(atomic.Int32)
	start := func(ctx context.Context, side string) (*sentryRelay, error) {
		if side != "forward" {
			return nil, errors.New("unexpected relay mode")
		}
		n.Add(1)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSentryForwardHelper$")
		cmd.Env = append(os.Environ(), "KUASAR_TEST_FORWARD_CHILD="+mode, "GORACE=atexit_sleep_ms=0")
		in, err := cmd.StdinPipe()
		if err != nil {
			return nil, err
		}
		out, err := cmd.StdoutPipe()
		if err != nil {
			return nil, err
		}
		cmd.Cancel = func() error { return in.Close() }
		cmd.WaitDelay = time.Second
		if err := cmd.Start(); err != nil {
			return nil, err
		}
		return &sentryRelay{cmd, in, out}, nil
	}
	f := &sentryForwards{ctx: ctx, gate: make(chan struct{}, 1), start: start}
	t.Cleanup(func() { cancel(); f.wait() })
	return &sentryProcess{forwards: f}, n, cancel
}

func TestSentryForwardGreeting(t *testing.T) {
	for _, mode := range []string{"legacy", "wrong", "partial"} {
		t.Run(mode, func(t *testing.T) {
			s, n, _ := testForwardDial(t, mode)
			legacy := errors.New("legacy")
			dial := s.forwardDial(func(time.Duration) (net.Conn, error) { return nil, legacy })
			for range 2 {
				c, err := dial(5 * time.Second)
				if err == nil {
					c.Close()
					t.Fatal("accepted invalid greeting")
				}
				if errors.Is(err, legacy) != (mode == "legacy") {
					t.Fatalf("unexpected fallback: %v", err)
				}
			}
			if mode == "legacy" && n.Load() != 1 {
				t.Fatalf("probed %d times", n.Load())
			}
		})
	}
}

// Race startup of parallel clients, then retire the shared transport with
// streams open. Every response must stay on the originating stream.
func TestRaceSentryForwardSession(t *testing.T) {
	s, n, cancel := testForwardDial(t, "echo")
	dial := s.forwardDial(nil)
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			c, err := dial(5 * time.Second)
			if err != nil {
				t.Error(err)
				return
			}
			defer c.Close()
			if _, err := c.Write([]byte{byte(i)}); err != nil {
				t.Error(err)
				return
			}
			var b [1]byte
			if _, err := io.ReadFull(c, b[:]); err != nil || b[0] != byte(i) {
				t.Errorf("stream %d read %d: %v", i, b[0], err)
			}
		})
	}
	wg.Wait()
	c, err := dial(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	cancel()
	s.forwards.wait()
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("old stream survived drain")
	}
	if n.Load() != 1 {
		t.Fatalf("started %d relays", n.Load())
	}
	if _, err := dial(time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("dial after drain: %v", err)
	}
}

func TestSentryForwardQueueDeadline(t *testing.T) {
	s, n, cancel := testForwardDial(t, "stall")
	dial := s.forwardDial(nil)
	result := make(chan error, 1)
	go func() { _, err := dial(5 * time.Second); result <- err }()
	for limit := time.Now().Add(time.Second); n.Load() == 0; {
		if time.Now().After(limit) {
			t.Fatal("relay did not start")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := dial(20 * time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queued dial: %v", err)
	}
	cancel()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("cancelled greeting succeeded")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stalled greeting pinned drain")
	}
	if n.Load() != 1 {
		t.Fatalf("queued client started another relay")
	}
}
