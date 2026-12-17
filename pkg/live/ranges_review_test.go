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
	request := func(off uint64) error { return s.fetchLayout(Background(ctx), off, off+4096) }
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
	go func() { done <- request(4 * 4096) }()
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
	if _, err := s.RunAtContext(demand, 4*4096, 4096); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
