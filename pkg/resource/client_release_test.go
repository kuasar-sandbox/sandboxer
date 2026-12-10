package resource

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func releaseTestClient(t *testing.T, handler func(*Message) (*Message, bool)) *Client {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "cleanup.sock")
	listener, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	var workers sync.WaitGroup
	var conns sync.Map
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			conns.Store(conn, struct{}{})
			workers.Add(1)
			go func() {
				defer workers.Done()
				defer conn.Close()
				defer conns.Delete(conn)
				for {
					req, err := ReadMessage(conn)
					if err != nil {
						return
					}
					reply, drop := handler(req)
					if drop {
						return
					}
					if reply != nil {
						if err := WriteMessage(conn, reply); err != nil {
							return
						}
					}
				}
			}()
		}
	}()
	client := &Client{SocketPath: sock, ClientID: releaseTestCID, SandboxID: "release-test", token: "original-token"}
	t.Cleanup(func() {
		client.Close()
		listener.Close()
		<-done
		conns.Range(func(key, value any) bool { key.(net.Conn).Close(); return true })
		workers.Wait()
	})
	return client
}

const releaseTestCID = "11111111111111111111111111111111"

func releaseTestReply(phase, token string) *Message {
	memory := uint64(128)
	if phase == PhaseReleased {
		memory = 0
	}
	return &Message{Type: TypeAck, Token: token, ClientFeatures: []string{FeatureClientInstances}, Account: &ClientAccount{
		ClientID: releaseTestCID, SandboxID: "release-test", Role: RoleRuntime, Phase: phase, Pool: "default", Revision: 2, Memory: memory,
		Process: ProcessIdentity{BootID: "00000000-0000-0000-0000-000000000000", PID: 1, StartTime: 1}, LeasePath: "/test/lease",
	}}
}

func TestClientReleaseReconnectRegistersExactCID(t *testing.T) {
	var registers, releases atomic.Int32
	client := releaseTestClient(t, func(req *Message) (*Message, bool) {
		if req.ClientID != releaseTestCID || req.SandboxID != "release-test" {
			t.Errorf("wrong cleanup identity: %+v", req)
		}
		switch req.Type {
		case TypeRegister:
			registers.Add(1)
			return releaseTestReply(PhaseActive, "restored-token"), false
		case TypeRelease:
			releases.Add(1)
			if req.Token != "restored-token" {
				t.Errorf("stale token: %s", req.Token)
			}
			return releaseTestReply(PhaseReleased, ""), false
		default:
			t.Errorf("cleanup must not Admit/StateSync: %s", req.Type)
			return &Message{Type: TypeError, Msg: "unexpected operation"}, false
		}
	})
	if err := client.Release("normal"); err != nil {
		t.Fatal(err)
	}
	client.Close()
	if err := client.Release("normal"); err != nil {
		t.Fatal(err)
	}
	if registers.Load() != 1 || releases.Load() != 1 || client.Token() != "" {
		t.Fatalf("register=%d release=%d token=%q", registers.Load(), releases.Load(), client.Token())
	}
}

func TestClientReleaseLostAckRecoversTerminalCID(t *testing.T) {
	var releases, registers atomic.Int32
	var ended atomic.Bool
	client := releaseTestClient(t, func(req *Message) (*Message, bool) {
		switch req.Type {
		case TypeRelease:
			releases.Add(1)
			if ended.Swap(true) {
				t.Error("repeated release after terminal recovery")
			}
			return nil, true
		case TypeRegister:
			registers.Add(1)
			if !ended.Load() {
				t.Error("registration before release")
			}
			return releaseTestReply(PhaseReleased, ""), false
		default:
			t.Errorf("unexpected cleanup: %s", req.Type)
			return nil, true
		}
	})
	if err := client.Connect(); err != nil {
		t.Fatal(err)
	}
	if err := client.Release("normal"); err != nil {
		t.Fatal(err)
	}
	if registers.Load() != 1 || releases.Load() != 1 || client.Token() != "" {
		t.Fatalf("register=%d release=%d token=%q", registers.Load(), releases.Load(), client.Token())
	}
}

func TestClientReleaseStaleTokenRestoresSession(t *testing.T) {
	var registers, releases atomic.Int32
	client := releaseTestClient(t, func(req *Message) (*Message, bool) {
		if req.Type == TypeRegister {
			registers.Add(1)
			return releaseTestReply(PhaseActive, "new-token"), false
		}
		if req.Type != TypeRelease {
			t.Errorf("unexpected cleanup: %s", req.Type)
		}
		releases.Add(1)
		if req.Token == "original-token" {
			return &Message{Type: TypeError, Reason: "session_required", Msg: "stale token"}, false
		}
		if req.Token != "new-token" {
			t.Errorf("wrong token: %s", req.Token)
		}
		return releaseTestReply(PhaseReleased, ""), false
	})
	if err := client.Connect(); err != nil {
		t.Fatal(err)
	}
	if err := client.Release("normal"); err != nil {
		t.Fatal(err)
	}
	if registers.Load() != 1 || releases.Load() != 2 {
		t.Fatalf("register=%d release=%d", registers.Load(), releases.Load())
	}
}

func TestClientReleaseRejectsUnprovenAcknowledgement(t *testing.T) {
	for _, kind := range []string{"missing", "other-cid", "active", "unknown-cid"} {
		t.Run(kind, func(t *testing.T) {
			var calls atomic.Int32
			client := releaseTestClient(t, func(req *Message) (*Message, bool) {
				calls.Add(1)
				if kind == "unknown-cid" {
					return &Message{Type: TypeError, Msg: "unknown CID"}, false
				}
				reply := releaseTestReply(PhaseReleased, "")
				switch kind {
				case "missing":
					reply.Account = nil
				case "other-cid":
					reply.Account.ClientID = "22222222222222222222222222222222"
				case "active":
					reply = releaseTestReply(PhaseActive, "")
				}
				return reply, false
			})
			if err := client.Connect(); err != nil {
				t.Fatal(err)
			}
			if err := client.Release("normal"); err == nil {
				t.Fatal("unproven release acknowledged")
			}
			if client.releasedCID != "" || client.Token() != "original-token" || calls.Load() != 1 {
				t.Fatal("rejected release mutated completion")
			}
		})
	}
}

func TestClientReleaseDeadlineIncludesReconnect(t *testing.T) {
	var requests atomic.Int32
	client := releaseTestClient(t, func(req *Message) (*Message, bool) { requests.Add(1); return nil, false })
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := client.ReleaseContext(ctx, "normal"); err == nil {
		t.Fatal("silent controller acknowledged")
	}
	if time.Since(start) > time.Second || requests.Load() != 1 || client.Token() != "original-token" {
		t.Fatal("cleanup exceeded context or discarded unresolved identity")
	}
}

func TestClientReleaseUnavailableControllerKeepsIdentity(t *testing.T) {
	client := &Client{SocketPath: filepath.Join(t.TempDir(), "missing.sock"), ClientID: releaseTestCID, SandboxID: "release-test", token: "original-token"}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := client.ReleaseContext(ctx, "normal"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unavailable: %v", err)
	}
	if time.Since(start) > time.Second || client.Token() != "original-token" || client.releasedCID != "" {
		t.Fatal("cleanup lost unresolved account")
	}
}

func TestClientReleaseRequiresCID(t *testing.T) {
	client := &Client{SocketPath: filepath.Join(t.TempDir(), "missing.sock")}
	if err := client.Release("normal"); err == nil {
		t.Fatal("unknown identity accepted as complete")
	}
}

// Release must not wait behind a concurrent, silent RPC beyond its own deadline.
func TestClientReleaseDeadlineWhileStateSyncHoldsRPCMutex(t *testing.T) {
	entered := make(chan struct{})
	unblock := make(chan struct{})
	defer close(unblock)
	client := releaseTestClient(t, func(req *Message) (*Message, bool) {
		if req.Type != TypeStateSync {
			t.Errorf("unexpected concurrent request: %s", req.Type)
		}
		close(entered)
		<-unblock
		return &Message{Type: TypeAck}, false
	})
	if err := client.Connect(); err != nil {
		t.Fatal(err)
	}
	rpcDone := make(chan error, 1)
	go func() {
		_, err := client.roundTripContext(context.Background(), &Message{Type: TypeStateSync}, time.Second)
		rpcDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("StateSync did not reach controller")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := client.ReleaseContext(ctx, "normal")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("release should time out on client lock, got %v", err)
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatal("release waited beyond context deadline")
	}
	unblock <- struct{}{}
	select {
	case err := <-rpcDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("StateSync did not finish")
	}
	if got := client.Token(); got != "original-token" {
		t.Fatalf("timed-out release must retain token, got %q", got)
	}
}

func TestClientStateSyncWriteBarrierPrecedesACK(t *testing.T) {
	received := make(chan struct{})
	allowACK := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(allowACK) }) }
	defer unblock()
	client := releaseTestClient(t, func(req *Message) (*Message, bool) {
		if req.Type != TypeStateSync {
			t.Errorf("unexpected request: %s", req.Type)
		}
		close(received)
		<-allowACK
		return &Message{Type: TypeAck, Token: "rotated-token"}, false
	})
	if err := client.Connect(); err != nil {
		t.Fatal(err)
	}
	guard, cancelGuard := context.WithCancel(context.Background())
	defer cancelGuard()
	written := make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		_, err := client.StateSyncContextOnWrite(context.Background(),
			StateSyncParams{SandboxID: "sandbox-1", PreviousToken: "original-token"},
			func() { close(written) }, guard)
		finished <- err
	}()
	select {
	case <-written:
	case <-time.After(time.Second):
		t.Fatal("write barrier not signaled")
	}
	select {
	case <-received:
	case <-time.After(time.Second):
		t.Fatal("no StateSync")
	}
	select {
	case <-finished:
		t.Fatal("finished before ACK")
	default:
	}
	cancelGuard() // A request already written must still drain its ACK.
	unblock()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("no StateSync reply")
	}
	if client.Token() != "rotated-token" {
		t.Fatal("token not rotated")
	}
}

// A parent cancellation between the outer reconnect guard and the serialized
// wire write must not create a new StateSync or rotate the reservation token.
func TestClientStateSyncStartGuardCanceledBeforeWrite(t *testing.T) {
	var received atomic.Int32
	client := releaseTestClient(t, func(req *Message) (*Message, bool) {
		if req.Type == TypeStateSync {
			received.Add(1)
		}
		return &Message{Type: TypeAck, Token: "unexpected-rotation"}, false
	})
	if err := client.Connect(); err != nil {
		t.Fatal(err)
	}
	startCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client.mu.Lock() // Stall between reconnect's guard and the actual wire write.
	ready := make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		close(ready)
		_, err := client.StateSyncContextOnWrite(context.Background(),
			StateSyncParams{SandboxID: "sandbox-1", PreviousToken: "original-token"},
			nil, startCtx)
		finished <- err
	}()
	<-ready
	cancel()
	client.mu.Unlock()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want canceled before wire write, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled StateSync did not return")
	}
	if received.Load() != 0 || client.Token() != "original-token" {
		t.Fatalf("unexpected StateSync after cancellation: received=%d token=%q", received.Load(), client.Token())
	}
}
