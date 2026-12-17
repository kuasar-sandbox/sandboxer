package live

import (
	"bytes"
	"context"
	"encoding/binary"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/internal/livepriority"
)

func TestDemandSectorThenCapture(t *testing.T) {
	ref := testRef(t, "overlay/sector")
	src := &testSparse{size: 2 << 30, unit: 2 << 30}
	ctx, sess := testSession(t, map[string]OpenArtifact{ref: rangeObject(ref, "overlay", src)}, 1)
	s, err := sess.Open(ctx, ref, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.ReadAt(ctx, make([]byte, 512), 0); err != nil {
		t.Fatal(err)
	}
	for off := uint64(0); off < src.Size(); {
		r, err := s.RunAtContext(Background(ctx), off, src.Size()-off)
		if err != nil || r.Kind() != sparse.Hole || r.End()%4096 != 0 || r.End() <= off {
			t.Fatalf("capture at %d: %v %v", off, r, err)
		}
		off = r.End()
	}
	if !s.ranges.complete(src.Size()) {
		t.Fatal("coverage incomplete")
	}
}

type fragmentedPrefix struct {
	*testSparse
	tail atomic.Int32
}

func (s *fragmentedPrefix) RunAt(off, limit uint64) (sparse.Run, error) {
	if off >= 1<<30 {
		s.tail.Add(1)
	}
	if off < 4<<20 {
		return testRun{s.testSparse, off, off + min(limit, 4096), sparse.RunKind((off / 4096) % 2)}, nil
	}
	return testRun{s.testSparse, off, off + limit, sparse.Hole}, nil
}

func TestCaptureWindowRecoversOnSparseTail(t *testing.T) {
	ref := testRef(t, "overlay/fragment")
	src := &fragmentedPrefix{testSparse: &testSparse{size: 4 << 30}}
	ctx, sess := testSession(t, map[string]OpenArtifact{ref: rangeObject(ref, "overlay", src)}, 1)
	s, err := sess.Open(ctx, ref, true)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for off := uint64(0); off < src.Size(); {
		r, err := s.RunAtContext(Background(ctx), off, src.Size()-off)
		if err != nil {
			t.Fatal(err)
		}
		off = r.End()
	}
	t.Logf("GET_RUNS over 3 GiB tail: %d", src.tail.Load())
	if got := src.tail.Load(); got > 40 || got < 20 || !s.ranges.complete(src.Size()) {
		t.Fatalf("3 GiB tail used %d lookups", got)
	}
}

func TestRangeReopenLegacyPhysicalBoundaries(t *testing.T) {
	for _, size := range []uint64{16, 32} {
		ref := testRef(t, "image/split")
		src := splitSource{&testSparse{size: 32}}
		ctx, sess := testSession(t, map[string]OpenArtifact{ref: rangeObject(ref, "image", src)}, 1)
		s, err := sess.Open(ctx, ref, false)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.RunAt(0, size); err != nil {
			t.Fatal(err)
		}
		s.Close()
		peer := rangePeer(t, ref, func(w http.ResponseWriter, r *http.Request) {
			f, err := ReadFrame(r.Body)
			if err != nil {
				return
			}
			reg, err := parseRegistration(f)
			if err != nil || reg.HaveLayout {
				t.Error("physical layout skipped on legacy peer")
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			write := func(f Frame) { WriteFrame(w, f); w.(http.Flusher).Flush() }
			m, _ := jsonFrame(MetaOp, 0, s.Metadata())
			write(m)
			runs, _, _ := carrier.EncodeRuns(r.Context(), src, 0, 32, MaxRuns, 0)
			write(Frame{Op: RunsOp, Payload: runs})
			for {
				f, err := ReadFrame(r.Body)
				if err != nil || f.Op == ReleaseOp {
					return
				}
				req, err := parseRead(f)
				if err != nil || req.offset%16+uint64(req.length) > 16 {
					write(errorFrame(f.ID, "RANGE"))
					return
				}
				write(Frame{Op: DataOp, ID: f.ID, Payload: append(binary.BigEndian.AppendUint64(nil, req.offset), sequence(int(req.offset), int(req.length))...)})
			}
		})
		next, err := peer.openKnown(ctx, ref, false, s)
		if err != nil {
			t.Fatal(err)
		}
		b := make([]byte, 32)
		if _, err := next.ReadAt(ctx, b, 0); err != nil || !bytes.Equal(b, sequence(0, 32)) {
			t.Fatalf("after %d bytes: %x %v", size, b, err)
		}
		next.Close()
	}
}

func TestRacePromoteQueuedRangeOnly(t *testing.T) {
	t.Run("layout", func(t *testing.T) { testQueuedDemand(t, false) })
	t.Run("read", func(t *testing.T) { testQueuedDemand(t, true) })
}

func testQueuedDemand(t *testing.T, data bool) {
	ref := testRef(t, "image/queued")
	started, release := make(chan struct{}, 8), make(chan struct{})
	defer close(release)
	src := &rangeProbe{&testSparse{size: 5 * 4096}, func(ctx context.Context, off, n uint64) error {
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
	const target = 4 * 4096
	if data {
		if _, err := s.RunAtContext(ctx, target, 4096); err != nil {
			t.Fatal(err)
		}
	}
	request := func(ctx context.Context) error {
		if data {
			_, err := s.ReadAt(ctx, make([]byte, 4096), target)
			return err
		}
		_, err := s.RunAtContext(ctx, target, 4096)
		return err
	}
	// Send exact, disjoint background requests without adjacent prefetch.
	for i := range 4 {
		go sess.request(Background(ctx), readKey{source: s, offset: uint64(i * 4096), length: 4096, mode: runsOnly}, 1)
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	done := make(chan error, 1)
	go func() { done <- request(Background(ctx)) }()
	sess.mu.Lock()
	reg := s.reg
	sess.mu.Unlock()
	for {
		reg.mu.Lock()
		sent := len(reg.pending) == 5
		reg.mu.Unlock()
		if sent {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	demand, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := sess.Demand(ref); err != nil {
		t.Fatal(err)
	}
	if err := request(demand); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestDemandUnalignedFirstWindow(t *testing.T) {
	for _, probe := range []bool{false, true} {
		ref := testRef(t, "overlay/unaligned")
		src := &testSparse{size: 8 << 20, unit: 8 << 20}
		ctx, sess := testSession(t, map[string]OpenArtifact{ref: rangeObject(ref, "overlay", src)}, 1)
		remote, err := sess.Open(ctx, ref, false)
		if err != nil {
			t.Fatal(err)
		}
		s, err := NewSwitchingSource(remote.Metadata(), remote)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		if probe {
			r, err := s.RunAtContext(ctx, 0, 512)
			if err != nil || r.End() != 512 {
				t.Fatal(r, err)
			}
		}
		src.layoutCalls.Store(0)
		r, err := s.RunAtContext(ctx, 512, src.size-512)
		if err != nil || r.Kind() != sparse.Hole || r.End() != 64<<10 || src.layoutCalls.Load() != 1 {
			t.Errorf("probe=%v first run %v, %v, %d lookups", probe, r, err, src.layoutCalls.Load())
		}
	}
}

type zeroPage struct{ *testSparse }

func (z zeroPage) RunAt(off, n uint64) (sparse.Run, error) {
	if off < 4096 {
		return testRun{z.testSparse, off, min(off+n, 4096), sparse.Zero}, nil
	}
	return testRun{z.testSparse, off, min(off+n, z.Size()), sparse.Hole}, nil
}

func TestLegacyLayoutHolesAfterSectorSwitch(t *testing.T) {
	ref := testRef(t, "overlay/sector-switch")
	const size = 1 << 20
	initial := &switchingTestBackend{Source: zeroPage{&testSparse{size: size}}, closed: make(chan struct{})}
	s, err := NewSwitchingSource(Metadata{Ref: ref, Role: "overlay", Entry: "data", Size: size, PayloadSize: size}, initial)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if run, err := s.RunAt(0, 512); err != nil || run.Kind() != sparse.Zero || run.End() != 512 {
		t.Fatal(run, err)
	}
	raw, err := sparse.NewSource(bytes.NewReader(make([]byte, size)), size, []sparse.Extent{{Offset: 4096, Size: size - 4096}})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.SwitchLocal(&switchingTestBackend{Source: raw, closed: make(chan struct{})}); err != nil {
		t.Fatal(err)
	}
	server, err := NewServer([32]byte{}, map[string]OpenArtifact{ref: rangeObject(ref, "overlay", s)}, 1)
	if err != nil {
		t.Fatal(err)
	}
	q := newWorkQueue(t.Context(), 2)
	defer q.close()
	session := rangePeer(t, ref, func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del(layoutHeader)
		server.serveArtifact(q, w, r)
	})
	old, err := session.Open(session.ctx, ref, false)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	if len(old.layout) < 3 || old.layout[0] != (layoutRun{start: 0, end: 512, kind: sparse.Zero}) {
		t.Fatal(old.layout)
	}
	for _, run := range old.layout[1:] {
		if run.start < 4096 {
			if run.kind != sparse.Data || run.end > 4096 {
				t.Fatal(run)
			}
		} else if run.kind != sparse.Hole || run.start%4096 != 0 || run.end%4096 != 0 {
			t.Fatal(run)
		}
	}
	if _, err := carrier.Prepare(t.Context(), "overlay", old); err != nil {
		t.Fatal(err)
	}
}

// The first Data page is physically split at byte 512. The following
// Hole must be safe to consume even at the end of a full RUNS frame.
type splitFirstPage struct{ *testSparse }

func (s splitFirstPage) RunAt(off, n uint64) (sparse.Run, error) {
	if off < 512 {
		return testRun{s.testSparse, off, min(off+n, 512), sparse.Data}, nil
	}
	if off < 4096 {
		return testRun{s.testSparse, off, min(off+n, 4096), sparse.Data}, nil
	}
	return testRun{s.testSparse, off, min(off+n, s.Size()), sparse.Hole}, nil
}

func TestLegacySplitDataBeforeHoleAcrossFrames(t *testing.T) {
	src := splitFirstPage{&testSparse{size: 1 << 20}}
	for _, maxRuns := range []int{1, 2, 3, 4, MaxRuns} {
		for pos := uint64(0); pos < src.Size(); {
			body, next, err := carrier.EncodeRuns(t.Context(), src, pos, src.Size(), maxRuns, 0)
			if err != nil {
				t.Fatal(err)
			}
			runs, end, err := parseRuns(Frame{Op: RunsOp, Payload: body}, pos, src.Size())
			if err != nil || end != next || next <= pos {
				t.Fatal(maxRuns, pos, next, end, err)
			}
			for _, r := range runs {
				if r.kind == sparse.Hole && (r.start%4096 != 0 || r.end%4096 != 0) {
					t.Fatal(maxRuns, r)
				}
			}
			pos = next
		}
	}
}

type layoutCostSource struct {
	*testSparse
	prefix        uint64
	calls, budget uint64
}

func (s *layoutCostSource) RunAt(off, n uint64) (sparse.Run, error) {
	s.calls++
	s.budget += n
	if off < s.prefix {
		kind := sparse.Data
		if off/4096%2 != 0 {
			kind = sparse.Zero
		}
		return testRun{s.testSparse, off, off + min(n, 4096), kind}, nil
	}
	return testRun{s.testSparse, off, off + n, sparse.Hole}, nil
}

func TestLayoutStrideBoundsColdLookupsAndFragmentedScans(t *testing.T) {
	for _, prefix := range []uint64{4096, 4 * 4096, layoutWindow} {
		src := &layoutCostSource{testSparse: &testSparse{size: layoutWindow}, prefix: prefix}
		_, next, err := carrier.EncodeRuns(t.Context(), src, 0, src.Size(), MaxRuns, 0)
		if err != nil {
			t.Fatal(err)
		}
		if prefix == layoutWindow {
			// Two full probes are enough to see fragmentation. Later probes
			// should request at most two pages on alternating 4 KiB runs.
			if next != MaxRuns*4096 || src.budget > 2*layoutWindow+MaxRuns*8192 {
				t.Fatalf("fragmented coverage %d, requested %d", next, src.budget)
			}
		} else if next != src.Size() || src.calls > prefix/4096+6 {
			t.Fatalf("%d-byte prefix: coverage %d, %d lookups", prefix, next, src.calls)
		}
	}
}

func TestRacePromoteLegacyLayoutInFlight(t *testing.T) {
	ref := testRef(t, "overlay/old-demand")
	entered := make(chan struct{})
	src := &rangeProbe{&testSparse{size: 4096}, func(ctx context.Context, _, _ uint64) error {
		close(entered)
		select {
		case <-livepriority.Demand(ctx):
			if readPriority(ctx) != 0 {
				return ErrProtocol
			}
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	server, err := NewServer([32]byte{}, map[string]OpenArtifact{ref: rangeObject(ref, "overlay", src)}, 1)
	if err != nil {
		t.Fatal(err)
	}
	q := newWorkQueue(t.Context(), 2)
	defer q.close()
	session := rangePeer(t, ref, func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del(layoutHeader)
		server.serveArtifact(q, w, r)
	})
	ctx, cancel := context.WithTimeout(session.ctx, 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		source, err := session.Open(ctx, ref, true)
		if err == nil {
			source.Close()
		}
		done <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := session.Demand(ref); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("stalled legacy OPEN")
	}
}

func TestRacePromoteDuringReacquire(t *testing.T) {
	for _, operation := range []string{"layout", "read", "open", "forwarded-open"} {
		t.Run(operation, func(t *testing.T) {
			a, b := testRef(t, "image/a"), testRef(t, "image/b")
			entered, release := make(chan struct{}), make(chan struct{})
			defer close(release)
			slow := &rangeProbe{&testSparse{size: 4096}, func(ctx context.Context, _, _ uint64) error {
				close(entered)
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}}
			ctx, sess := testSession(t, map[string]OpenArtifact{
				a: rangeObject(a, "image", &testSparse{size: 4096}),
				b: rangeObject(b, "image", slow),
			}, 2)
			src, err := sess.Open(ctx, a, true)
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close()
			if operation == "read" {
				if _, err := src.RunAtContext(ctx, 0, 4096); err != nil {
					t.Fatal(err)
				}
			}
			other, err := sess.Open(ctx, b, true)
			if err != nil {
				t.Fatal(err)
			}
			defer other.Close()
			go other.RunAtContext(Background(ctx), 0, 4096)
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			forwarded := make(chan struct{})
			run := func(ctx context.Context) error {
				if operation == "open" || operation == "forwarded-open" {
					if operation == "forwarded-open" {
						ctx = livepriority.Background(ctx, forwarded)
					}
					opened, err := sess.Open(ctx, a, true)
					if err == nil {
						opened.Close()
					}
					return err
				}
				if operation == "read" {
					_, err := src.ReadAt(ctx, make([]byte, 4096), 0)
					return err
				}
				_, err := src.RunAtContext(ctx, 0, 4096)
				return err
			}
			done := make(chan error, 1)
			go func() { done <- run(Background(ctx)) }()
			// The background slot belongs to B. Wait for A to request it
			// before joining the call as a foreground reader.
			for {
				sess.mu.Lock()
				waiting := other.reg != nil && other.reg.contenders[1] > 0 && src.reg == nil
				sess.mu.Unlock()
				if waiting {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			demand, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			if operation == "forwarded-open" {
				close(forwarded)
			} else if operation == "open" {
				if err := sess.Demand(a); err != nil {
					t.Fatal(err)
				}
			} else if err := run(demand); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-demand.Done():
				t.Fatal(demand.Err())
			}
		})
	}
}

// A competing background OPEN must not retire a live registration. Demand
// on an independent page can still use it, even before the waiter cancels.
func TestRaceCompetingOpenWithdrawal(t *testing.T) {
	for _, step := range []string{"waiting", "canceled", "background-after-cancel", "one-slot-canceled"} {
		t.Run(step, func(t *testing.T) {
			a, b := testRef(t, "overlay/a"), testRef(t, "overlay/b")
			entered, release := make(chan struct{}), make(chan struct{})
			defer close(release)
			slow := &rangeProbe{&testSparse{size: 8192}, func(ctx context.Context, off, _ uint64) error {
				if off != 0 {
					return nil
				}
				close(entered)
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}}
			slots, priority := uint32(2), 1
			if step == "one-slot-canceled" {
				slots, priority = 1, 0
			}
			ctx, sess := testSession(t, map[string]OpenArtifact{
				a: rangeObject(a, "overlay", slow),
				b: rangeObject(b, "overlay", &testSparse{size: 4096}),
			}, slots)
			src, err := sess.Open(ctx, a, true)
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close()
			go src.RunAtContext(Background(ctx), 0, 4096)
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			compete, cancel := context.WithCancel(ctx)
			ended := make(chan error, 1)
			go func() {
				other, err := sess.Open(compete, b, priority == 1)
				if err == nil {
					other.Close()
				}
				ended <- err
			}()
			defer cancel()
			for {
				sess.mu.Lock()
				pending := src.reg != nil && src.reg.contenders[priority] > 0
				sess.mu.Unlock()
				if pending {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			if step != "waiting" {
				cancel()
				if err := <-ended; err != context.Canceled {
					t.Fatal("competing open", err)
				}
			}
			demand, stop := context.WithTimeout(ctx, time.Second)
			defer stop()
			if step == "background-after-cancel" {
				demand = Background(demand)
			}
			var page [1]byte
			if n, err := src.ReadAt(demand, page[:], 4096); err != nil || n != 1 {
				t.Fatalf("independent read: %d %v", n, err)
			}
			if step == "waiting" {
				cancel()
				if err := <-ended; err != context.Canceled {
					t.Fatal("competing open", err)
				}
			}
		})
	}
}
