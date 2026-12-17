package live

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"golang.org/x/net/http2"
)

type rangeProbe struct {
	*testSparse
	query func(context.Context, uint64, uint64) error
}

func (p *rangeProbe) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	if err := p.query(ctx, off, limit); err != nil {
		return nil, err
	}
	return p.RunAt(off, limit)
}
func (p *rangeProbe) Close() error { return nil }

func rangeObject(ref, role string, src sparse.Source) OpenArtifact {
	return func(context.Context) (*Artifact, error) {
		return &Artifact{Metadata: Metadata{Ref: ref, Role: role, Entry: "data", Size: src.Size(), PayloadSize: src.Size()}, Source: src, Close: func() error { return nil }}, nil
	}
}

func TestDemandLayoutOpensAtMetadataAndReadsOnlyTail(t *testing.T) {
	for _, role := range []string{"E", "overlay", "image"} {
		t.Run(role, func(t *testing.T) {
			const size = 1<<40 + 27
			ref := testRef(t, role+"/tail")
			src := &rangeProbe{&testSparse{size: size}, func(_ context.Context, off, n uint64) error {
				if off != size-22 || n != 22 {
					return errors.New("visited cold body")
				}
				return nil
			}}
			ctx, sess := testSession(t, map[string]OpenArtifact{ref: rangeObject(ref, role, src)}, 1)
			s, err := sess.Open(ctx, ref, false)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if s.ranges == nil || len(s.layout) != 0 || src.layoutCalls.Load() != 0 || s.ranges.complete(size) {
				t.Fatal("opened with an eager or falsely complete layout")
			}
			stable, err := NewSwitchingSource(s.Metadata(), s)
			if err != nil {
				t.Fatal(err)
			}
			defer stable.Close()
			b := make([]byte, 22)
			if n, err := stable.ReadAt(ctx, b, size-22); err != nil || n != len(b) || !bytes.Equal(b, sequence(size-22, len(b))) {
				t.Fatalf("tail %x %v", b, err)
			}
			calls := src.layoutCalls.Load()
			run, err := stable.RunAt(size-21, 9)
			if err != nil || run.Kind() != sparse.Data || run.End() != size-12 || src.layoutCalls.Load() != calls {
				t.Fatalf("tail cache %v %v", run, err)
			}
			if s.ranges.complete(size) {
				t.Fatal("tail advertised as whole layout")
			}
		})
	}
}

func TestDemandLayoutPreservesParentAndExplicitZero(t *testing.T) {
	ref := testRef(t, "overlay/layer")
	src := &testSparse{size: 9 * 4096, unit: 4096}
	ctx, sess := testSession(t, map[string]OpenArtifact{ref: testObject(t, ref, "overlay", src, nil)}, 1)
	s, err := sess.Open(ctx, ref, false)
	if err != nil {
		t.Fatal(err)
	}
	parent, _ := sparse.NewSource(bytes.NewReader(bytes.Repeat([]byte{71}, int(src.size))), src.size, nil)
	layered := fetch.NewLayered(s, &switchingTestBackend{Source: parent, closed: make(chan struct{})})
	defer layered.Close()
	for _, p := range []struct {
		off  uint64
		want byte
	}{{4097, 0}, {1, 71}, {8193, 1}} {
		var b [1]byte
		if _, err := layered.ReadAt(ctx, b[:], p.off); err != nil || b[0] != p.want {
			t.Fatalf("offset %d: %d %v", p.off, b[0], err)
		}
	}
	if src.reads.Load() != 1 {
		t.Fatal("read hidden payload")
	}
}

func TestCaptureAfterUnalignedForegroundProbe(t *testing.T) {
	ref := testRef(t, "overlay/partial")
	src := &testSparse{size: 3 * 4096, unit: 4096}
	ctx, sess := testSession(t, map[string]OpenArtifact{ref: testObject(t, ref, "overlay", src, nil)}, 1)
	s, err := sess.Open(ctx, ref, false)
	if err != nil {
		t.Fatal(err)
	}
	stable, err := NewSwitchingSource(s.Metadata(), s)
	if err != nil {
		t.Fatal(err)
	}
	defer stable.Close()
	for _, off := range []uint64{0, 99, 4097} {
		if _, err := stable.RunAt(off, 3); err != nil {
			t.Fatal(err)
		}
	}
	for off := uint64(0); off < src.Size(); off += 4096 {
		r, err := stable.RunAtContext(Background(ctx), off, src.Size()-off)
		if err != nil || r.End() != off+4096 || r.Kind() != sparse.RunKind(off/4096) {
			t.Fatalf("capture at %d: %v %v", off, r, err)
		}
	}
	if !s.ranges.complete(src.Size()) {
		t.Fatal("incomplete capture")
	}
}

func TestRangeCacheOverlapAndConflict(t *testing.T) {
	c := &layoutCache{}
	for _, page := range [][]layoutRun{
		{{sparse.Data, 8, 12}}, {{sparse.Data, 0, 3}}, {{sparse.Zero, 5, 6}},
		{{sparse.Data, 1, 4}, {sparse.Zero, 4, 7}, {sparse.Data, 7, 10}},
	} {
		if c.complete(12) {
			t.Fatal("coverage gap lost")
		}
		if err := c.add(page); err != nil {
			t.Fatal(err)
		}
	}
	if !c.complete(12) || len(c.runs) != 3 {
		t.Fatalf("incorrect union: %+v", c)
	}
	local, err := c.localSnapshot(12)
	if err != nil || !local.complete(12) || &local.runs[0] != &c.runs[0] {
		t.Fatalf("complete layout copied or lost on switch: %v", err)
	}
	if err := c.add([]layoutRun{{sparse.Data, 2, 4}, {sparse.Zero, 4, 8}}); !errors.Is(err, ErrProtocol) || c.complete(12) {
		t.Fatal("conflicting overlap accepted")
	}
	if _, _, err := c.lookup(0, 1); !errors.Is(err, ErrProtocol) {
		t.Fatal("reused poisoned layout")
	}
	if _, err := c.localSnapshot(12); !errors.Is(err, ErrProtocol) {
		t.Fatal("accepted conflict before switch")
	}
	if run, hit, err := local.lookup(5, 12); err != nil || !hit || run.kind != sparse.Zero || run.end != 7 {
		t.Fatalf("retired transport changed local view: %v %v", run, err)
	}
}

func TestRaceDemandCancellationCoalescesAndDrains(t *testing.T) {
	ref := testRef(t, "overlay/cancel")
	src := newStalledLayout()
	ctx, sess := testSession(t, map[string]OpenArtifact{ref: rangeObject(ref, "overlay", src)}, 1)
	s, err := sess.Open(ctx, ref, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	query, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 2)
	for range 2 {
		go func() { _, err := s.RunAtContext(query, 1, 2); done <- err }()
	}
	select {
	case <-src.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for {
		sess.mu.Lock()
		call := sess.calls[readKey{source: s, offset: 1, length: 2, mode: runsOnly}]
		ok := call != nil && call.waiters == 2
		sess.mu.Unlock()
		if ok {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	for range 2 {
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
	select {
	case <-src.drained:
	case <-ctx.Done():
		t.Fatal("layout not cancelled")
	}
}

func TestRaceCapturePipelinesWindowsAndReservesDemand(t *testing.T) {
	ref := testRef(t, "image/cold")
	started, release := make(chan struct{}, 8), make(chan struct{})
	src := &rangeProbe{&testSparse{size: 8 * layoutWindow}, func(ctx context.Context, off, n uint64) error {
		if readPriority(ctx) == 0 {
			return nil
		}
		started <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	ctx, sess := testSession(t, map[string]OpenArtifact{ref: rangeObject(ref, "image", src)}, 1)
	s, err := sess.Open(ctx, ref, true)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	done := make(chan error, 1)
	go func() { _, err := s.RunAtContext(Background(ctx), 0, src.Size()); done <- err }()
	for range 4 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("serial windows")
		}
	}
	_, err = s.RunAtContext(ctx, 19, 1)
	close(release)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil || !s.ranges.complete(src.Size()) {
		t.Fatalf("coverage %v %v", s.ranges.runs, err)
	}
}

// Exercise the actual HTTP/2 registration boundary with a v1-only peer
// (ignoring the offer), an unsolicited response and broken range replies.
func rangePeer(t *testing.T, ref string, handler http.HandlerFunc) *Session {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	key := [32]byte{1}
	scope, err := Scope([]string{ref})
	if err != nil {
		t.Fatal(err)
	}
	a, b := net.Pipe()
	go func() {
		defer b.Close()
		c, err := AuthenticateServer(ctx, b, key, scope)
		if err != nil {
			return
		}
		(&http2.Server{}).ServeConn(c, &http2.ServeConnOpts{Context: ctx, Handler: handler})
	}()
	s, err := NewSession(ctx, a, key, &scope)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close(); cancel() })
	return s
}

func TestRangeNegotiationAndStrictResponses(t *testing.T) {
	for _, test := range []string{"legacy", "bad-echo", "truncated", "wrong-id", "wrong-start", "overrun", "conflict"} {
		t.Run(test, func(t *testing.T) {
			ref := testRef(t, "E/protocol")
			var opened atomic.Int32
			src := &testSparse{size: 1024}
			sess := rangePeer(t, ref, func(w http.ResponseWriter, r *http.Request) {
				opened.Add(1)
				f, err := ReadFrame(r.Body)
				if err != nil {
					return
				}
				reg, err := parseRegistration(f)
				if err != nil || reg.HaveLayout || r.Header.Get(layoutHeader) != rangeLayout {
					t.Error("invalid offer")
					return
				}
				w.Header().Set("Content-Type", "application/octet-stream")
				if test != "legacy" {
					w.Header().Set(layoutHeader, rangeLayout)
				}
				if test == "bad-echo" {
					w.Header().Add(layoutHeader, "unknown")
				}
				m, _ := jsonFrame(MetaOp, 0, Metadata{Ref: ref, Role: "E", Entry: "sandbox", Size: src.size})
				WriteFrame(w, m)
				w.(http.Flusher).Flush()
				if test == "legacy" {
					b, _, _ := carrier.EncodeRuns(r.Context(), src, 0, src.size, MaxRuns, 0)
					WriteFrame(w, Frame{Op: RunsOp, Payload: b})
					w.(http.Flusher).Flush()
				} else if test != "bad-echo" {
					req, err := ReadFrame(r.Body)
					if err != nil || req.Op != getRunsOp {
						return
					}
					b, _, _ := carrier.EncodeRuns(r.Context(), src, 8, 12, MaxRuns, 0)
					switch test {
					case "wrong-id":
						req.ID++
					case "wrong-start":
						b[7]++
					case "truncated":
						b = b[:len(b)-1]
					case "overrun":
						b[18]++
					case "conflict":
						b[10] = byte(sparse.Hole)
					}
					WriteFrame(w, Frame{Op: RunsOp, ID: req.ID, Payload: b})
					w.(http.Flusher).Flush()
				}
				io.Copy(io.Discard, r.Body)
			})
			s, err := sess.Open(sess.ctx, ref, false)
			if err == nil {
				defer s.Close()
				if test == "legacy" {
					if s.ranges != nil || len(s.layout) != 1 {
						t.Fatal("old server did not use full layout")
					}
					return
				}
				if test == "conflict" {
					if err = s.ranges.add([]layoutRun{{sparse.Data, 9, 10}}); err != nil {
						t.Fatal(err)
					}
				}
				// Force an overlapping in-flight response even if the cache knows its edge.
				_, err = sess.request(sess.ctx, readKey{source: s, offset: 8, length: 4, mode: runsOnly}, 0)
			}
			if !errors.Is(err, ErrProtocol) || opened.Load() != 1 {
				t.Fatalf("unexpected retry or result: %d %v", opened.Load(), err)
			}
		})
	}
}

// A legacy consumer still sends the original REGISTER and no layout offer.
func TestServerLegacyOpenAndNonDiskRoles(t *testing.T) {
	for _, role := range []string{"overlay", "memory", "S"} {
		t.Run(role, func(t *testing.T) {
			ref := testRef(t, role+"/legacy")
			src := &testSparse{size: 12, unit: 4}
			server, err := NewServer([32]byte{}, map[string]OpenArtifact{ref: rangeObject(ref, role, src)}, 1)
			if err != nil {
				t.Fatal(err)
			}
			q := newWorkQueue(t.Context(), 2)
			defer q.close()
			s := rangePeer(t, ref, func(w http.ResponseWriter, r *http.Request) {
				if role == "overlay" {
					r.Header.Del(layoutHeader)
				}
				server.serveArtifact(q, w, r)
			})
			source, err := s.Open(s.ctx, ref, false)
			if err != nil {
				t.Fatal(err)
			}
			defer source.Close()
			if source.ranges != nil || len(source.layout) != 3 {
				t.Fatal("legacy or memory OPEN lost complete coverage")
			}
		})
	}
}

type splitSource struct{ *testSparse }

func (s splitSource) RunAt(off, limit uint64) (sparse.Run, error) {
	return s.testSparse.RunAt(off, min(limit, 16-off%16))
}
func TestCascadeReadAcrossPhysicalSplitsAfterSwitch(t *testing.T) {
	ref := testRef(t, "image/split")
	initial := &switchingTestBackend{Source: &testSparse{size: 512}, closed: make(chan struct{})}
	local := &switchingTestBackend{Source: splitSource{&testSparse{size: 512}}, closed: make(chan struct{})}
	mid, err := NewSwitchingSource(Metadata{Ref: ref, Role: "image", Entry: "image", Size: 512}, initial)
	if err != nil {
		t.Fatal(err)
	}
	defer mid.Close()
	ctx, sess := testSession(t, map[string]OpenArtifact{ref: rangeObject(ref, "image", mid)}, 1)
	s, err := sess.Open(ctx, ref, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	old, err := s.RunAt(15, 128)
	if err != nil || old.End() != 143 {
		t.Fatalf("initial run: %v %v", old, err)
	}
	if err := mid.SwitchLocal(local); err != nil {
		t.Fatal(err)
	}
	mid.WaitRemoteDrained()
	select {
	case <-initial.closed:
	default:
		t.Fatal("old source still pinned")
	}
	b := make([]byte, 128)
	if _, err := old.ReadAt(ctx, b, 0); err != nil || !bytes.Equal(b, sequence(15, len(b))) {
		t.Fatalf("old extent: %x %v", b, err)
	}
	if _, err := s.ReadAt(ctx, b, 200); err != nil || !bytes.Equal(b, sequence(200, len(b))) {
		t.Fatalf("new extent: %x %v", b, err)
	}
}

func TestRangePrefixProgressAndPartialReopen(t *testing.T) {
	ref := testRef(t, "overlay/prefix")
	src := &testSparse{size: MaxRuns * 3, unit: 1}
	var opens atomic.Int64
	ctx, sess := testSession(t, map[string]OpenArtifact{ref: testObject(t, ref, "overlay", src, &opens)}, 1)
	s, err := sess.Open(ctx, ref, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.RunAt(0, s.Size()); err != nil || src.layoutCalls.Load() != MaxRuns || s.ranges.complete(s.Size()) {
		t.Fatalf("first prefix: %d %v", src.layoutCalls.Load(), err)
	}
	s.Close()
	s, err = sess.Open(ctx, ref, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for off := uint64(0); off < s.Size(); {
		r, err := s.RunAtContext(Background(ctx), off, s.Size()-off)
		if err != nil || r.Kind() != sparse.RunKind(off%3) || r.End() != off+1 {
			t.Fatalf("prefix at %d: %v %v", off, r, err)
		}
		off = r.End()
	}
	if !s.ranges.complete(s.Size()) || opens.Load() != 2 || src.layoutCalls.Load() != s.Size() {
		t.Fatalf("opened %d, probes %d", opens.Load(), src.layoutCalls.Load())
	}
}

func TestRaceRangeHandoffDoesNotPublishRetiredLayout(t *testing.T) {
	t.Run("direct", func(t *testing.T) { testRangeHandoff(t, false) })
	t.Run("session", func(t *testing.T) { testRangeHandoff(t, true) })
}

func testRangeHandoff(t *testing.T, negotiated bool) {
	entered, release := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const page = 4096
	initial := &rangeProbe{&testSparse{size: 3 * page, unit: page}, func(ctx context.Context, off, n uint64) error {
		if off == page {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}}
	local, err := sparse.NewSource(bytes.NewReader(append(make([]byte, 2*page), sequence(2*page, page)...)), 3*page, []sparse.Extent{{Size: page}})
	if err != nil {
		t.Fatal(err)
	}
	ref := testRef(t, "image/zero")
	meta := Metadata{Ref: ref, Role: "image", Entry: "image", Size: 3 * page, PayloadSize: 3 * page}
	var stream fetch.Stream = initial
	if negotiated {
		_, session := testSession(t, map[string]OpenArtifact{ref: rangeObject(ref, "image", initial)}, 1)
		peer, err := session.Open(ctx, ref, false)
		if err != nil {
			t.Fatal(err)
		}
		meta, stream = peer.Metadata(), peer
	}
	mid, err := NewSwitchingSource(meta, stream)
	if err != nil {
		t.Fatal(err)
	}
	defer mid.Close()
	// Expose only the last part of an explicit zero before the switch.
	old, err := mid.RunAt(page+1024, page-1024)
	if err != nil || old.Kind() != sparse.Zero {
		t.Fatalf("original zero %v %v", old, err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := mid.RunAtContext(ctx, page, page)
		done <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Hold one lookup after acquireBackend but before its cache read.
	held, err := mid.acquireBackend()
	if err != nil {
		t.Fatal(err)
	}
	drop := sync.OnceFunc(func() { mid.releaseBackend(held) })
	defer drop()
	if err := mid.SwitchLocal(&switchingTestBackend{Source: local, closed: make(chan struct{})}); err != nil {
		t.Fatal(err)
	}
	// The local encoding stores the zero as data. A delayed RPC must not
	// change the prefix now exposed to another registration.
	prefix, err := mid.RunAt(page, page)
	close(release)
	if err != nil || prefix.Kind() != sparse.Data || prefix.End() != old.Offset() {
		t.Fatalf("local prefix %v %v", prefix, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	got, retry, heldErr := mid.backendRun(ctx, held, page, page)
	drop()
	if heldErr != nil || !retry || got != nil {
		t.Fatalf("late hit on retired backend: got %v, retry=%v, err=%v, local %v", got, retry, heldErr, prefix)
	}
	mid.WaitRemoteDrained()
	for _, r := range []sparse.Run{old, prefix} {
		got, err := mid.RunAtContext(Background(ctx), r.Offset(), page)
		if err != nil || got.Kind() != r.Kind() || got.End() != r.End() {
			t.Fatalf("unstable layout %v %v", got, err)
		}
	}
}
