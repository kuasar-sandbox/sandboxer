package holder

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/internal/livepriority"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
)

type pendingRuns struct {
	fetch.Stream
	started chan bool
}

func (s *pendingRuns) RunAtContext(ctx context.Context, off, n uint64) (sparse.Run, error) {
	s.started <- livepriority.IsBackground(ctx)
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

type cascadeProbe struct {
	fetch.Stream
	run func(context.Context, uint64, uint64) (sparse.Run, error)
}

func (p *cascadeProbe) RunAtContext(ctx context.Context, off, n uint64) (sparse.Run, error) {
	return p.run(ctx, off, n)
}

func TestRacePromoteThroughFollower(t *testing.T) {
	ctx := boundedContext(t)
	ref := liveRef(t, "fixture")
	connect := func(src sparse.Source) *live.Source {
		t.Helper()
		key := [32]byte{1}
		server, err := live.NewServer(key, map[string]live.OpenArtifact{ref: func(context.Context) (*live.Artifact, error) {
			return &live.Artifact{Metadata: live.Metadata{Ref: ref, Role: "overlay", Entry: "overlay", Size: src.Size(), PayloadSize: src.Size()}, Source: src, Close: func() error { return nil }}, nil
		}}, 1)
		if err != nil {
			t.Fatal(err)
		}
		client, peer := net.Pipe()
		go server.ServeConn(ctx, peer)
		session, err := live.NewSession(ctx, client, key, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { session.Close() })
		s, err := session.Open(ctx, ref, true)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}

	// Saturate only A's background workers, then pass a pending request
	// through B's actual Unix follower and join it from C.
	started, release := make(chan struct{}, 4), make(chan struct{})
	defer close(release)
	forwarded := make(chan bool, 1)
	var upstream *live.Source
	store, _, _, r, data := fixtureConfigured(t, func(b *testBackend) {
		raw := b.stream
		upstream = connect(&cascadeProbe{raw, func(ctx context.Context, off, n uint64) (sparse.Run, error) {
			if off < 4 {
				started <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return raw.RunAt(off, n)
		}})
		b.stream = &cascadeProbe{upstream, func(ctx context.Context, off, n uint64) (sparse.Run, error) {
			forwarded <- livepriority.IsBackground(ctx)
			return upstream.RunAtContext(ctx, off, n)
		}}
	})
	middle, err := Open(ctx, store, r.ID, localStream(data))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { middle.Close() })
	downstream := connect(middle)
	for i := range 4 {
		go upstream.RunAtContext(live.Background(ctx), uint64(i), 1)
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	off := downstream.Size() - 4096
	done := make(chan error, 1)
	go func() { _, err := downstream.RunAtContext(live.Background(ctx), off, 4096); done <- err }()
	select {
	case bg := <-forwarded:
		if !bg {
			t.Fatal("upstream lookup was not background")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	demand, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if _, err := downstream.RunAtContext(demand, off, 4096); err != nil {
		t.Fatal("foreground lookup waited for upstream background capacity", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-demand.Done():
		t.Fatal(demand.Err())
	}
}

func TestRaceLiveFollowerReservesDemandSlot(t *testing.T) {
	started := make(chan bool, MaxPending+1)
	store, _, _, r, data := fixtureConfigured(t, func(b *testBackend) { b.stream = &pendingRuns{b.stream, started} })
	ctx := boundedContext(t)
	s, err := Open(ctx, store, r.ID, localStream(data))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	background, cancel := context.WithCancel(live.Background(ctx))
	defer cancel()
	done := make(chan error, MaxPending)
	for i := range MaxPending {
		go func() { _, err := s.RunAtContext(background, uint64(i), 1); done <- err }()
		if i < MaxPending-1 {
			select {
			case bg := <-started:
				if !bg {
					t.Fatal("background request promoted")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	select {
	case <-started:
		t.Fatal("background request took the last slot")
	case <-time.After(40 * time.Millisecond):
	}
	demand, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	if _, err := s.RunAtContext(demand, 4096, 1); err != nil {
		t.Fatal(err)
	}
	if <-started {
		t.Fatal("demand demoted")
	}
	cancel()
	for range MaxPending {
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
}
