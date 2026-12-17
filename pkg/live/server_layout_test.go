package live

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

type stalledLayout struct {
	*testSparse
	entered, drained, stop chan struct{}
}

func newStalledLayout() *stalledLayout {
	return &stalledLayout{&testSparse{size: 4096}, make(chan struct{}), make(chan struct{}), make(chan struct{})}
}

func (s *stalledLayout) RunAtContext(ctx context.Context, _, _ uint64) (sparse.Run, error) {
	close(s.entered)
	defer close(s.drained)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.stop:
		return nil, ErrProtocol
	}
}

// A disconnect must drain the active lookup before releasing the reader pin.
func TestRaceServerRegistrationCancelsLayoutBeforeUnpin(t *testing.T) {
	src := newStalledLayout()
	released := make(chan struct{})
	ref := testRef(t, "overlay/stalled-layout")
	ctx, session := testSession(t, map[string]OpenArtifact{ref: func(context.Context) (*Artifact, error) {
		return &Artifact{
			Metadata: Metadata{Ref: ref, Role: "memory", Entry: "memory", Size: src.Size(), PayloadSize: src.Size()},
			Source:   src,
			Close: func() error {
				select {
				case <-src.drained:
				default:
					t.Error("released pin before layout query drained")
				}
				close(released)
				return nil
			},
		}, nil
	}}, 1)
	defer close(src.stop)
	query, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		s, err := session.Open(query, ref, false)
		if s != nil {
			s.Close()
		}
		done <- err
	}()
	select {
	case <-src.entered:
	case err := <-done:
		t.Fatalf("open skipped cancellable layout: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-released:
	case <-ctx.Done():
		t.Fatal("registration retained the source pin")
	}
}

// A cancelled READ must free the sole worker for the next foreground read.
func TestRaceServerReadCancelsLayoutAndReleasesWorker(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	q := newWorkQueue(ctx, 0) // only the reserved foreground worker
	defer q.close()
	src := newStalledLayout()
	defer close(src.stop)
	stream := &serverStream{ctx: ctx, artifact: &Artifact{Source: src, Metadata: Metadata{Size: src.Size()}}, queue: q, out: make(chan serverResponse, 1)}
	query, cancel := context.WithCancel(ctx)
	defer cancel()
	go stream.read(query, 1, readRequest{length: 1}, dataOnly, &serverRead{})
	select {
	case <-src.entered:
	case <-stream.out:
		t.Fatal("READ skipped cancellable layout")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	select {
	case response := <-stream.out:
		f := response.frame
		if f.Op != ErrorOp || f.ID != 1 || !bytes.Equal(f.Payload, errorFrame(1, "CANCELLED").Payload) {
			t.Fatalf("unexpected READ reply: %+v", f)
		}
		response.written()
	case <-ctx.Done():
		t.Fatal("READ did not release the layout query")
	}
	next := q.submit(&work{ctx: ctx, run: func() Frame { return Frame{Op: DataOp} }})
	select {
	case f := <-next:
		if f.Op != DataOp {
			t.Fatal(f)
		}
	case <-ctx.Done():
		t.Fatal("layout query retained the worker")
	}
}
