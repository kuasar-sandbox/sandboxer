package live

import (
	"context"
	"fmt"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestIndependentRegistration(t *testing.T) {
	warmRef, slowRef, fastRef := testRef(t, "overlay/warm"), testRef(t, "overlay/slow"), testRef(t, "overlay/fast")
	entered, release := make(chan struct{}), make(chan struct{})
	unlock := sync.OnceFunc(func() { close(release) })
	defer unlock()
	base := testObject(t, slowRef, "overlay", &testSparse{size: 8192}, nil)
	ctx, session := testSession(t, map[string]OpenArtifact{
		warmRef: testObject(t, warmRef, "overlay", &testSparse{size: 8192}, nil),
		fastRef: testObject(t, fastRef, "overlay", &testSparse{size: 8192}, nil),
		slowRef: func(ctx context.Context) (*Artifact, error) {
			close(entered)
			select {
			case <-release:
				return base(ctx)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}, 32)
	warm, err := session.Open(ctx, warmRef, false)
	if err != nil {
		t.Fatal(err)
	}
	defer warm.Close()
	if session.conn.State().MaxConcurrentStreams != 32 {
		t.Fatal("peer limit not learned")
	}
	slowDone := make(chan error, 1)
	go func() {
		source, err := session.Open(ctx, slowRef, true)
		if source != nil {
			source.Close()
		}
		slowDone <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	request, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	fast, err := session.Open(request, fastRef, false)
	if fast != nil {
		fast.Close()
	}
	unlock()
	if slowErr := <-slowDone; slowErr != nil {
		t.Fatal(slowErr)
	}
	if err != nil {
		t.Fatalf("independent foreground registration waited for unrelated response headers despite free H2 slots: %v", err)
	}
}

func TestForegroundWorkerReservation(t *testing.T) {
	ref := testRef(t, "overlay/worker-test")
	entered, release := make(chan struct{}, 4), make(chan struct{})
	unlock := sync.OnceFunc(func() { close(release) })
	defer unlock()
	source := &testSparse{size: 8192}
	source.read = func(ctx context.Context, data []byte, offset uint64) (int, error) {
		if offset < 4 {
			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		for i := range data {
			data[i] = byte(offset + uint64(i))
		}
		return len(data), nil
	}
	ctx, session := testSession(t, map[string]OpenArtifact{ref: testObject(t, ref, "overlay", source, nil)}, 32)
	opened, err := session.Open(ctx, ref, false)
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	done := make(chan error, 4)
	for offset := range 4 {
		go func() {
			_, err := opened.ReadAt(Background(ctx), make([]byte, 1), uint64(offset))
			done <- err
		}()
	}
	for range 4 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	request, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	_, err = opened.ReadAt(request, make([]byte, 1), 100)
	unlock()
	for range 4 {
		if e := <-done; e != nil {
			t.Fatal(e)
		}
	}
	if err != nil {
		t.Fatalf("foreground read waited behind four blocked background workers: %v", err)
	}
}

// Directly exercise the connection admission API with distinct logical sources;
// no server worker or stream limit can account for the seventeenth wait here.
func TestForegroundQuotaAcrossSources(t *testing.T) {
	ctx := t.Context()
	session := &Session{changed: make(chan struct{})}
	for i := range 16 {
		call := &readCall{ctx: ctx, key: readKey{source: &Source{ref: fmt.Sprint(i)}}}
		_, release, err := session.reserve(call, 1)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
	}
	request, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	call := &readCall{ctx: request, key: readKey{source: &Source{ref: "independent-source"}}}
	_, release, err := session.reserve(call, 1)
	if release != nil {
		release()
	}
	if err != nil {
		t.Fatalf("a new source inherited the unrelated sources' connection-wide 16-request quota: %v", err)
	}
}

func TestDefaultServerDoesNotImposeStreamCap(t *testing.T) {
	for _, limit := range []uint32{0, math.MaxInt32, math.MaxInt32 + 1, math.MaxUint32} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			ref := testRef(t, "overlay/default-streams")
			ctx, session := testSession(t, map[string]OpenArtifact{ref: testObject(t, ref, "overlay", &testSparse{size: 512}, nil)}, limit)
			source, err := session.Open(ctx, ref, false)
			if err != nil {
				t.Fatal(err)
			}
			defer source.Close()
			if got := session.conn.State().MaxConcurrentStreams; got != math.MaxInt32 {
				t.Fatalf("stream limit=%d, want %d", got, math.MaxInt32)
			}
		})
	}
}

func TestLayoutPromotionBeforeQueueSubmission(t *testing.T) {
	q := &workQueue{ctx: t.Context(), wake: make(chan struct{})}
	var priority atomic.Uint32
	priority.Store(1)
	owner := new(int)
	w := &work{owner: owner, priority: 1, promotion: &priority, bytes: 100}
	priority.Store(0)
	q.promote(owner)
	q.submit(w)
	got, _ := q.take(true)
	if got != w {
		t.Fatal("layout queued behind background after promotion")
	}
}

func TestSharedWorkersPreserveBackgroundByteShare(t *testing.T) {
	q := &workQueue{ctx: t.Context(), wake: make(chan struct{})}
	for i := range 9 {
		q.submit(&work{owner: i, priority: 0, bytes: 512})
	}
	background := &work{owner: "background", priority: 1, bytes: 512}
	q.submit(background)
	for range 8 {
		got, _ := q.take(false)
		if got == background {
			t.Fatal("unexpected scheduling")
		}
	}
	got, _ := q.take(false)
	if got != background {
		t.Fatal("background did not receive its byte share")
	}
}

func TestInitialSettingsWakeIndependentRegistration(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	slowRef, fastRef := testRef(t, "overlay/initial-slow"), testRef(t, "overlay/initial-fast")
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	server, err := NewServer([32]byte{}, map[string]OpenArtifact{
		slowRef: func(ctx context.Context) (*Artifact, error) {
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return testObject(t, slowRef, "overlay", &testSparse{size: 512}, nil)(ctx)
		},
		fastRef: testObject(t, fastRef, "overlay", &testSparse{size: 512}, nil),
	}, 32)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	settings := make(chan struct{})
	sendSettings := sync.OnceFunc(func() { close(settings) })
	defer sendSettings()
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		tunnel, err := AuthenticateServer(ctx, conn, [32]byte{}, server.Scope())
		if err != nil {
			return
		}
		select {
		case <-settings:
			server.serveAuthenticated(ctx, tunnel)
		case <-ctx.Done():
		}
	}()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	session, err := NewSession(ctx, conn, [32]byte{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	slowDone := make(chan error, 1)
	go func() {
		source, err := session.Open(ctx, slowRef, true)
		if source != nil {
			source.Close()
		}
		slowDone <- err
	}()
	for {
		session.mu.Lock()
		n := len(session.streams)
		session.mu.Unlock()
		if n == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	fastDone := make(chan error, 1)
	go func() {
		source, err := session.Open(ctx, fastRef, false)
		if source != nil {
			source.Close()
		}
		fastDone <- err
	}()
	// Wait until demand has entered admission while peer SETTINGS is unknown.
	for {
		session.mu.Lock()
		n := session.demandReaders
		session.mu.Unlock()
		if n == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	sendSettings()
	select {
	case err := <-fastDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("SETTINGS did not wake demand admission", ctx.Err())
	}
	release()
	if err := <-slowDone; err != nil {
		t.Fatal(err)
	}
}
