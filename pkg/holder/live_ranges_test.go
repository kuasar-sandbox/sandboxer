package holder

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
)

type pendingRuns struct {
	fetch.Stream
	started chan bool
}

func (s *pendingRuns) RunAtContext(ctx context.Context, off, n uint64) (sparse.Run, error) {
	s.started <- live.IsBackground(ctx)
	if off < MaxPending {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.Stream.RunAt(off, n)
}

func TestRaceLiveFollowerCancelAndPriority(t *testing.T) {
	started := make(chan bool, MaxPending+1)
	store, _, _, r, data := fixtureConfigured(t, func(b *testBackend) { b.stream = &pendingRuns{b.stream, started} })
	ctx := boundedContext(t)
	s, err := Open(ctx, store, r.ID, localStream(data))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i := range MaxPending {
		query, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { _, err := s.RunAtContext(query, uint64(i), 1); done <- err }()
		select {
		case bg := <-started:
			if bg {
				t.Error("foreground demoted")
			}
		case <-ctx.Done():
			cancel()
			t.Fatal(ctx.Err())
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
	next, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if _, err := s.RunAtContext(next, 4096, 1); err != nil {
		t.Fatal("blocked after cancellation", err)
	}
}
func TestLiveFollowerBackgroundLayout(t *testing.T) {
	started := make(chan bool, 1)
	store, _, _, r, data := fixtureConfigured(t, func(b *testBackend) { b.stream = &pendingRuns{b.stream, started} })
	ctx := boundedContext(t)
	s, err := Open(ctx, store, r.ID, localStream(data))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.RunAtContext(live.Background(ctx), 4096, s.Size()-4096); err != nil {
		t.Fatal(err)
	}
	if !<-started {
		t.Fatal("background layout reached provider at foreground priority")
	}
}
func TestLiveFollowerSectorBeforePublication(t *testing.T) {
	store, _, _, r, data := fixtureConfigured(t, func(b *testBackend) {
		size := b.stream.Size()
		raw, err := sparse.NewSource(bytes.NewReader(make([]byte, size)), size, []sparse.Extent{{Size: 4096}})
		if err != nil {
			t.Fatal(err)
		}
		m := live.Metadata{Ref: liveRef(t, "fixture"), Role: "overlay", Entry: "overlay", Size: size, PayloadSize: size}
		stable, err := live.NewSwitchingSource(m, &testStream{Source: raw})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { stable.Close() })
		b.open = func(context.Context, string) (fetch.Stream, Metadata, error) {
			s, err := stable.Borrow()
			return s, b.metadata, err
		}
	})
	ctx := boundedContext(t)
	open := func() *Source {
		s, err := Open(ctx, store, r.ID, localStream(data))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	if r, err := open().RunAt(0, 512); err != nil || r.Kind() != sparse.Hole || r.End() != 512 {
		t.Fatal(r, err)
	}
	if _, err := carrier.Prepare(ctx, "overlay", open()); err != nil {
		t.Fatal(err)
	}
}
