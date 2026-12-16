package artifact

import (
	"bytes"
	"context"
	"errors"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
)

type checkpointReadFunc func([]byte, int64) (int, error)

func (f checkpointReadFunc) ReadAt(p []byte, off int64) (int, error) {
	return f(p, off)
}

func TestCheckpointStreamSparseTwoPass(t *testing.T) {
	ctx := context.Background()
	body := make([]byte, 5<<20)
	for i := range body {
		body[i] = byte(i/4096 + 1)
	}
	hole := sparse.Extent{Offset: 2<<20 + 4096, Size: 4096}
	src, err := sparse.NewSource(bytes.NewReader(body), uint64(len(body)), []sparse.Extent{hole})
	if err != nil {
		t.Fatal(err)
	}
	var want bytes.Buffer
	_, digest, err := tarstream.WriteTo(ctx, &want, "sandbox", src)
	if err != nil {
		t.Fatal(err)
	}
	var read atomic.Uint64
	r := bytes.NewReader(body)
	counted, err := sparse.NewSource(checkpointReadFunc(func(p []byte, off int64) (int, error) {
		read.Add(uint64(len(p)))
		return r.ReadAt(p, off)
	}), uint64(len(body)), []sparse.Extent{hole})
	if err != nil {
		t.Fatal(err)
	}
	stream := &checkpointStream{Source: counted}
	defer stream.close()
	for pass := 1; pass <= 2; pass++ {
		var got bytes.Buffer
		_, actual, err := tarstream.WriteTo(ctx, &got, "sandbox", stream)
		if err != nil || digest != actual || !bytes.Equal(want.Bytes(), got.Bytes()) {
			t.Fatalf("pass %d: digest %s, error %v", pass, actual, err)
		}
		if n := read.Load(); n != uint64(pass)*(src.Size()-hole.Size) {
			t.Fatalf("pass %d: read %d bytes", pass, n)
		}
	}
}

func TestCheckpointStreamPrefetchError(t *testing.T) {
	ctx := context.Background()
	const size = 256 << 10
	failed := errors.New("prefetch failed")
	var read atomic.Uint64
	source, err := sparse.NewSource(checkpointReadFunc(func(p []byte, off int64) (int, error) {
		read.Add(uint64(len(p)))
		if off == size {
			return 0, failed
		}
		return len(p), nil
	}), 2*size, nil)
	if err != nil {
		t.Fatal(err)
	}
	stream := &checkpointStream{Source: source}
	defer stream.close()
	run, err := stream.RunAt(0, source.Size())
	if err != nil || read.Load() != 0 {
		t.Fatalf("metadata walk: %v, read %d", err, read.Load())
	}
	buf := make([]byte, size)
	if _, err := run.ReadAt(ctx, buf, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := run.ReadAt(ctx, buf, size); !errors.Is(err, failed) {
		t.Fatalf("prefetch error: %v", err)
	}
}

func TestCheckpointStreamNoDataBuffersForHoles(t *testing.T) {
	const data, hole = 64 << 10, 4096
	var holes []sparse.Extent
	for i := range 256 {
		holes = append(holes, sparse.Extent{Offset: uint64(i*(data+hole) + data), Size: hole})
	}
	var read atomic.Uint64
	src, err := sparse.NewSource(checkpointReadFunc(func(p []byte, off int64) (int, error) {
		read.Add(uint64(len(p)))
		return len(p), nil
	}), uint64(len(holes)*(data+hole)), holes)
	if err != nil {
		t.Fatal(err)
	}
	s := &checkpointStream{Source: src}
	defer s.close()
	buf := make([]byte, data)
	for _, h := range holes {
		r, err := s.RunAt(h.Offset-data, data)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.ReadAt(t.Context(), buf, 0); err != nil {
			t.Fatal(err)
		}
		if s.next.ready != nil {
			<-s.next.ready
		}
		if s.next.buf != nil || s.current.buf != nil {
			t.Fatal("allocated data window for a hole")
		}
	}
	if got := read.Load(); got != uint64(len(holes)*data) {
		t.Fatalf("read %d data bytes", got)
	}
}

func TestCheckpointStreamWaitsForReaderOnClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size = 256 << 10
		started, release := make(chan struct{}), make(chan struct{})
		src, err := sparse.NewSource(checkpointReadFunc(func(p []byte, off int64) (int, error) {
			if off == size {
				close(started)
				<-release
			}
			return len(p), nil
		}), 2*size, nil)
		if err != nil {
			t.Fatal(err)
		}
		s := &checkpointStream{Source: src}
		run, err := s.RunAt(0, 2*size)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		buf := make([]byte, size)
		if _, err := run.ReadAt(ctx, buf, 0); err != nil {
			t.Fatal(err)
		}
		<-started
		cancel()
		if _, err := run.ReadAt(ctx, buf, size); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancellation: %v", err)
		}
		done := make(chan struct{})
		go func() { s.close(); close(done) }()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("released pin with a read still in flight")
		default:
		}
		close(release)
		<-done
		if _, err := run.ReadAt(t.Context(), buf, size); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("read after close: %v", err)
		}
	})
}

type waitingPrefetchSource struct {
	sparse.Source
	started chan struct{}
}

func (s waitingPrefetchSource) RunAt(off, limit uint64) (sparse.Run, error) {
	run, err := s.Source.RunAt(off, limit)
	if err != nil || off == 0 {
		return run, err
	}
	return waitingPrefetchRun{Run: run, started: s.started}, nil
}

type waitingPrefetchRun struct {
	sparse.Run
	started chan struct{}
}

func (r waitingPrefetchRun) ReadAt(ctx context.Context, _ []byte, _ uint64) (int, error) {
	close(r.started)
	<-ctx.Done()
	return 0, ctx.Err()
}

func TestCheckpointStreamCanceledPrefetch(t *testing.T) {
	for _, mode := range []string{"before-start", "in-flight", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const size = 128 << 10
				data := make([]byte, 2*size)
				data[size] = 42
				started := make(chan struct{})
				s := &checkpointStream{Source: waitingPrefetchSource{publishSource(t, data), started}}
				defer s.close()
				run, err := s.RunAt(0, s.Size())
				if err != nil {
					t.Fatal(err)
				}
				buf := make([]byte, size)
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				if mode == "before-start" {
					cancel()
					s.prefetch(ctx, size)
				} else {
					if _, err := run.ReadAt(ctx, buf, 0); err != nil {
						t.Fatal(err)
					}
					<-started
					if mode == "in-flight" {
						cancel()
					}
					<-ctx.Done()
				}
				n, err := run.ReadAt(t.Context(), buf, size)
				if err != nil || n != size || !bytes.Equal(buf, data[size:]) {
					t.Fatalf("read with fresh context: n=%d err=%v", n, err)
				}
			})
		})
	}
}

type failedPrefetchDestination struct{ started <-chan struct{} }

func (w failedPrefetchDestination) Write(p []byte) (int, error) {
	if len(p) >= 64<<10 {
		<-w.started
		return 0, syscall.ENOSPC
	}
	return len(p), nil
}

func TestCheckpointStreamCancelsPrefetchOnWriteFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		raw := publishSource(t, bytes.Repeat([]byte{1}, 2*checkpointWindowSize))
		started := make(chan struct{})
		s := &checkpointStream{Source: waitingPrefetchSource{raw, started}}
		_, _, err := tarstream.WriteTo(ctx, failedPrefetchDestination{started}, "sandbox", s)
		if !errors.Is(err, syscall.ENOSPC) {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() { s.close(); close(done) }()
		synctest.Wait()
		select {
		case <-done:
			if ctx.Err() != nil {
				t.Fatal("parent was canceled")
			}
		default:
			cancel()
			<-done
			t.Fatal("close waited for the caller to cancel the parent")
		}
	})
}

// A pending disk lookup can block before the prefetch reaches ReadAt.
type waitingLayoutSource struct {
	sparse.Source
	entered, release chan struct{}
}

func (s waitingLayoutSource) RunAt(off, limit uint64) (sparse.Run, error) {
	return s.RunAtContext(context.Background(), off, limit)
}
func (s waitingLayoutSource) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	if off != 0 {
		close(s.entered)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.release:
		}
	}
	return s.Source.RunAt(off, limit)
}

// Closing or canceling a speculative layout lookup must drain the goroutine
// without waiting for the peer, or leaking its error into a fresh reader.
func TestRaceCheckpointStreamLayoutCancellation(t *testing.T) {
	for _, mode := range []string{"write-failure", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const size = checkpointWindowSize
				raw := publishSource(t, bytes.Repeat([]byte{7}, 2*size))
				src := waitingLayoutSource{raw, make(chan struct{}), make(chan struct{})}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				s := &checkpointStream{Source: src}
				defer s.close()
				defer close(src.release)
				if mode == "write-failure" {
					_, _, err := tarstream.WriteTo(ctx, failedPrefetchDestination{src.entered}, "sandbox", s)
					if !errors.Is(err, syscall.ENOSPC) {
						t.Fatal(err)
					}
					done := make(chan struct{})
					go func() { s.close(); close(done) }()
					synctest.Wait()
					select {
					case <-done:
						if ctx.Err() != nil {
							t.Fatal("parent canceled")
						}
					default:
						t.Fatal("close blocked on layout lookup")
					}
					return
				}
				run, err := s.RunAt(0, raw.Size())
				if err != nil {
					t.Fatal(err)
				}
				buf := make([]byte, size)
				if _, err = run.ReadAt(ctx, buf, 0); err != nil {
					t.Fatal(err)
				}
				<-src.entered
				cancel()
				synctest.Wait()
				select {
				case <-s.next.ready:
				default:
					t.Fatal("prefetch ignored cancellation")
				}
				clear(buf)
				if _, err = run.ReadAt(t.Context(), buf, size); err != nil || buf[0] != 7 {
					t.Fatalf("fresh read inherited cancellation: %v", err)
				}
			})
		})
	}
}

func TestCheckpointExportLayoutContextScopedToOperation(t *testing.T) {
	f := newDiffCheckpointFixture(t)
	storage, err := NewProcessStorage(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	pins, err := storage.PinDiffCheckpoints(t.Context(), f.dir, f.cp)
	if err != nil {
		t.Fatal(err)
	}
	defer pins.Close()
	ctx, cancel := context.WithCancel(t.Context())
	first := pins.content(ctx, pins.Root)
	cancel()
	if _, err = first.RunAt(0, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("lookup ignored export cancellation: %v", err)
	}
	first.close()
	next := pins.content(t.Context(), pins.Root)
	defer next.close()
	if _, err = next.RunAt(0, 1); err != nil {
		t.Fatal("canceled operation poisoned pin", err)
	}
}
