package live

import (
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

func TestSourceGroupsCoalesceAliasesAndKeepEnumerationOwner(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ref := testRef(t, "E/group")
	key := [32]byte{7}
	server, err := NewServer(key, map[string]OpenArtifact{ref: testObject(t, ref, "E", &testSparse{size: 4096}, nil)}, 4)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	var connections atomic.Int64
	var servers sync.WaitGroup
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			connections.Add(1)
			servers.Add(1)
			go func() { defer servers.Done(); _ = server.ServeConn(ctx, conn) }()
		}
	}()
	ep, _ := ParseEndpoint("tcp:" + listener.Addr().String())
	set, err := NewSourceSet(ctx, key, []Input{{Endpoint: ep}, {Source: "A", Endpoint: ep}, {Source: "B", Endpoint: ep}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { set.Close(); listener.Close(); <-acceptDone; servers.Wait() }()
	group, _ := set.Group("")
	a, _ := set.Group("A")
	b, _ := set.Group("B")
	if group != a || a != b {
		t.Fatal("same endpoint created multiple groups")
	}
	if _, err := set.Group("missing"); err == nil {
		t.Fatal("missing alias fell back to another source")
	}
	var callers sync.WaitGroup
	for i := range 12 {
		callers.Add(1)
		go func() {
			defer callers.Done()
			g := []*Group{group, a, b}[i%3]
			session, err := g.Session(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			source, err := session.Open(ctx, ref, false)
			if err != nil {
				t.Error(err)
				return
			}
			source.Close()
		}()
	}
	callers.Wait()
	session, err := group.Session(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for {
		session.mu.Lock()
		empty := len(session.streams) == 0
		changed := session.changed
		session.mu.Unlock()
		if empty {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	again, err := b.Session(ctx)
	if err != nil || again != session || connections.Load() != 1 {
		t.Fatalf("enumeration lost connection: %v, connections=%d", err, connections.Load())
	}
	source, err := again.Open(ctx, ref, false)
	if err != nil {
		t.Fatal(err)
	}
	source.Close()
}

func TestRunFDAliasesShareOneOwnerButDifferentNumbersCannotDup(t *testing.T) {
	a, _ := socketPair(t)
	b, _ := socketPair(t)
	fd := Endpoint{Network: "fd", FD: 3}
	set, err := NewSourceSet(context.Background(), [32]byte{}, []Input{{Endpoint: fd}, {Source: "A", Endpoint: fd}}, map[int]*os.File{3: a})
	if err != nil {
		t.Fatal(err)
	}
	first, _ := set.Group("")
	alias, _ := set.Group("A")
	if first != alias || len(set.groups) != 1 {
		t.Fatal("same FD number did not share its owner")
	}
	set.Close()
	second := Endpoint{Network: "fd", FD: 4}
	if _, err := NewSourceSet(context.Background(), [32]byte{}, []Input{{Endpoint: fd}, {Source: "A", Endpoint: second}}, map[int]*os.File{3: a, 4: a}); err == nil {
		t.Fatal("different numbers aliasing one socket accepted")
	}
	set, err = NewSourceSet(context.Background(), [32]byte{}, []Input{{Endpoint: fd}, {Source: "A", Endpoint: second}}, map[int]*os.File{3: a, 4: b})
	if err != nil {
		t.Fatal(err)
	}
	defer set.Close()
	first, _ = set.Group("")
	alias, _ = set.Group("A")
	if first == alias {
		t.Fatal("independent sockets collapsed")
	}
}

func TestReconnectChecksPreviouslyAuthenticatedScope(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	key := [32]byte{3}
	one, two := testRef(t, "E/first"), testRef(t, "E/replacement")
	first, _ := NewServer(key, map[string]OpenArtifact{one: testObject(t, one, "E", &testSparse{}, nil)}, 1)
	second, _ := NewServer(key, map[string]OpenArtifact{two: testObject(t, two, "E", &testSparse{}, nil)}, 1)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	done := make(chan struct{})
	var accepted atomic.Int64
	go func() {
		defer close(done)
		for _, server := range []*Server{first, second} {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			_ = server.ServeConn(ctx, conn)
		}
	}()
	ep, _ := ParseEndpoint("tcp:" + listener.Addr().String())
	set, err := NewSourceSet(ctx, key, []Input{{Endpoint: ep}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer set.Close()
	group, _ := set.Group("")
	session, err := group.Session(ctx)
	if err != nil {
		t.Fatal(err)
	}
	session.Close()
	if _, err := group.Session(ctx); !errors.Is(err, ErrScopeChanged) {
		t.Fatalf("changed scope: %v", err)
	}
	if accepted.Load() != 2 {
		t.Fatalf("unexpected fallback/retry count %d", accepted.Load())
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestRemoteSourceSurvivesReplacementFDWithoutChangingLayout(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	key := [32]byte{0x42}
	ref := testRef(t, "overlay/replace")
	data := &testSparse{size: 16384, unit: 64}
	server, err := NewServer(key, map[string]OpenArtifact{ref: testObject(t, ref, "overlay", data, nil)}, 1)
	if err != nil {
		t.Fatal(err)
	}
	connect := func() *os.File {
		a, b := socketPair(t)
		peer, err := net.FileConn(b)
		if err != nil {
			t.Fatal(err)
		}
		b.Close()
		go server.ServeConn(ctx, peer)
		return a
	}
	first := connect()
	set, err := NewSourceSet(ctx, key, []Input{{Endpoint: Endpoint{Network: "fd", FD: 3}}}, map[int]*os.File{3: first})
	if err != nil {
		t.Fatal(err)
	}
	first.Close()
	defer set.Close()
	group, _ := set.Group("")
	source, err := group.Open(ctx, ref, false)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	run, err := source.RunAt(128, 32)
	if err != nil {
		t.Fatal(err)
	}
	var b [32]byte
	if _, err = run.ReadAt(ctx, b[:], 0); err != nil || b[0] != 128 {
		t.Fatalf("initial read: %x %v", b, err)
	}
	session, err := group.Session(ctx)
	if err != nil {
		t.Fatal(err)
	}
	session.Close()
	if _, err = run.ReadAt(ctx, b[:], 0); !errors.Is(err, ErrNewConnection) {
		t.Fatalf("dead FD did not require replacement: %v", err)
	}
	next := connect()
	if err = group.ReplaceFD(ctx, next); err != nil {
		t.Fatal(err)
	}
	if _, err = next.Stat(); err != nil {
		t.Fatalf("replacement original was closed: %v", err)
	}
	next.Close()
	// Another consumer may get to the replacement session first.
	peer, err := group.Open(ctx, ref, false)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if peer.known.ranges != source.known.ranges {
		t.Fatal("replacement lost the partial coverage")
	}
	if _, err = run.ReadAt(ctx, b[:], 0); err != nil || b[0] != 128 {
		t.Fatalf("borrowed run did not recover: %x %v", b, err)
	}
	if source.Metadata().Ref != ref || source.current.ranges != source.known.ranges || source.known.ranges == nil || source.known.ranges.complete(data.Size()) {
		t.Fatal("replacement changed immutable source")
	}
	if r, err := source.RunAt(64, 32); err != nil || r.Kind() != sparse.Zero {
		t.Fatalf("uncached range after replacement: %v %v", r, err)
	}
}
