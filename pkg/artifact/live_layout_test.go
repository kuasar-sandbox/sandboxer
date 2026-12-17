package artifact

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tailzip"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

type pendingLiveLayout struct {
	sparse.Source
	wait bool
}

func (*pendingLiveLayout) Close() error { return nil }
func (s *pendingLiveLayout) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	if s.wait {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.Source.RunAt(off, limit)
}

// Disconnecting a registration must drain both blocked lookups and queued
// reads without closing the shared pin or cancelling the next registration.
func TestRaceLiveFrozenLayoutCancellation(t *testing.T) {
	for _, path := range []string{"root", "overlay", "layered", "layered-read", "holder-cascade"} {
		t.Run(path, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				raw := publishSource(t, bytes.Repeat([]byte{7}, 4096))
				pending := &pendingLiveLayout{Source: raw, wait: true}
				view, err := diffstore.NewFrozenView(pending, diffstore.Info{LogicalSize: 4096, DiffID: "disk", CurrentCheckpoint: "C"}, "capture", 0)
				if err != nil {
					t.Fatal(err)
				}
				defer view.Close()
				var src sparse.Source = &liveFrozenSource{Source: view}
				switch path {
				case "holder-cascade":
					src = &liveHolderSource{Stream: &liveReader{Stream: pending, release: func() {}}}
				case "root":
					cfg, _ := publishPortable(t, "")
					first, err := sandboxfile.BuildSourceContext(t.Context(), view, nil, cfg)
					if err != nil {
						t.Fatal(err)
					}
					root, err := sandboxfile.Open(t.Context(), borrowSource(first))
					if err != nil {
						t.Fatal(err)
					}
					defer root.Close()
					src, err = sandboxfile.BuildSourceContext(t.Context(), root.Payload, nil, cfg)
					if err != nil {
						t.Fatal(err)
					}
				case "layered", "layered-read":
					src = layeredRewriteValues([]*rewriteValue{{payload: src}, {payload: raw}})
				}
				shared := &liveFrozenSource{Source: src}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() {
					var err error
					if path == "layered-read" {
						_, err = shared.ReadAt(ctx, make([]byte, 1), 0)
					} else {
						_, err = shared.RunAtContext(ctx, 0, 4096)
					}
					done <- err
				}()
				synctest.Wait()
				select {
				case err := <-done:
					t.Fatalf("lookup bypassed pending layout: %v", err)
				default:
				}
				other, stop := context.WithCancel(t.Context())
				defer stop()
				queued := make(chan error, 1)
				go func() { _, err := shared.ReadAt(other, make([]byte, 1), 0); queued <- err }()
				synctest.Wait()
				stop()
				if err := <-queued; !errors.Is(err, context.Canceled) {
					t.Fatal("queued read", err)
				}
				cancel()
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Fatal("in-flight layout", err)
				}
				pending.wait = false
				run, err := shared.RunAtContext(t.Context(), 0, 4096)
				if err != nil || run.Kind() != sparse.Data || run.End() != 4096 {
					t.Fatalf("fresh registration: %v %v", run, err)
				}
				var buf [1]byte
				if _, err := run.ReadAt(t.Context(), buf[:], 0); err != nil || buf[0] != 7 {
					t.Fatalf("fresh read: %v %v", buf, err)
				}
			})
		})
	}
}

func TestRacePublicationLayoutCancellation(t *testing.T) {
	for _, op := range []string{"reuse", "rewrite-left", "rewrite-right"} {
		t.Run(op, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				raw := publishSource(t, bytes.Repeat([]byte{7}, 4096))
				src := &pendingLiveLayout{Source: raw, wait: true}
				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)
				go func() {
					switch op {
					case "reuse":
						done <- consumeLocationSource(ctx, src)
					case "rewrite-left":
						done <- compareSparseStreams(ctx, src, raw)
					case "rewrite-right":
						done <- compareSparseStreams(ctx, raw, src)
					}
				}()
				synctest.Wait()
				cancel()
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Fatalf("layout cancellation: %v", err)
				}
				src.wait = false
				if err := consumeLocationSource(t.Context(), src); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

// Hold just the prefix on the first publisher. A cancellation or a different
// extent must not need that prefix to make progress.
type blockedPrefix struct {
	sparse.Source
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (p *blockedPrefix) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	if off == 0 {
		p.once.Do(func() { close(p.entered) })
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-p.release:
		}
	}
	return p.Source.RunAt(off, limit)
}

func layoutSession(t *testing.T, server *live.Server, key [32]byte, ref string) *live.SwitchingSource {
	t.Helper()
	a, b := net.Pipe()
	go server.ServeConn(t.Context(), b)
	session, err := live.NewSession(t.Context(), a, key, nil)
	requireDiskIO(t, err)
	t.Cleanup(func() { session.Close() })
	source, err := session.Open(t.Context(), ref, false)
	requireDiskIO(t, err)
	stable, err := live.NewSwitchingSource(source.Metadata(), source)
	requireDiskIO(t, err)
	t.Cleanup(func() { stable.Close() })
	return stable
}

func coldOverlay(t *testing.T) (*live.SwitchingSource, *blockedPrefix) {
	t.Helper()
	p := &blockedPrefix{Source: publishSource(t, bytes.Repeat([]byte{7}, 8192)), entered: make(chan struct{}), release: make(chan struct{})}
	key := [32]byte{1}
	// Use a direct publisher here. A non-concurrent frozen input must
	// continue to serialize its own I/O.
	owner := newLivePublishTarget()
	ref, err := owner.put(t.Context(), RoleOverlay, p, liveIdentity{Anchor: "prefix"})
	requireDiskIO(t, err)
	meta := owner.objects[ref].metadata
	server, err := live.NewServer(key, map[string]live.OpenArtifact{ref: func(context.Context) (*live.Artifact, error) {
		return &live.Artifact{Metadata: meta, Source: p, Close: func() error { return nil }}, nil
	}}, 1)
	requireDiskIO(t, err)
	return layoutSession(t, server, key, ref), p
}

func (p *blockedPrefix) wait(t *testing.T) {
	t.Helper()
	select {
	case <-p.entered:
	case <-time.After(4 * time.Second):
		t.Fatal("no prefix lookup")
	}
}

func TestRaceColdOverlayPublication(t *testing.T) {
	for _, mode := range []string{"local", "bundle", "capture"} {
		for _, wrapper := range []string{"direct", "owned", "section"} {
			t.Run(mode+"/"+wrapper, func(t *testing.T) {
				up, p := coldOverlay(t)
				release := sync.OnceFunc(func() { close(p.release) })
				defer release()
				var src sparse.Source = up
				switch wrapper {
				case "owned":
					src = carrier.WithOwner(up, up)
				case "section":
					src = carrier.BindSection(tailzip.Section{Source: up, Length: 4096})
				}
				var publish func(context.Context) error
				if mode == "capture" {
					sink := snapshot.NewFileSink(t.TempDir(), "capture", nil, false, nil)
					publish = func(ctx context.Context) error {
						_, _, err := sink.AbsorbOverlaySource(ctx, src)
						return err
					}
				} else {
					pub := modePublisher(t, modeStorage(t), t.TempDir(), "", mode)
					publish = func(ctx context.Context) error {
						_, err := pub.PublishLayer(ctx, RoleOverlay, src)
						return err
					}
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- publish(ctx) }()
				p.wait(t)
				cancel()
				select {
				case err := <-done:
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("publish cancellation: %v", err)
					}
				case <-time.After(time.Second):
					release()
					t.Fatalf("publish waited for upstream release: %v", <-done)
				}
				release()
				requireDiskIO(t, publish(t.Context()))
			})
		}
	}
}

func TestRaceIndependentLivePlanDemand(t *testing.T) {
	up, p := coldOverlay(t)
	owner := newLivePublishTarget()
	plan := &LivePlan{owner: owner}
	t.Cleanup(func() { plan.Close() })
	ref, err := owner.put(t.Context(), RoleOverlay, up, liveIdentity{Anchor: "second"})
	requireDiskIO(t, err)
	key := [32]byte{2}
	server, err := plan.Server(key, 1)
	requireDiskIO(t, err)
	down := layoutSession(t, server, key, ref)
	release := sync.OnceFunc(func() { close(p.release) })
	defer release()
	done := make(chan error, 1)
	go func() {
		_, err := down.RunAtContext(live.Background(t.Context()), 0, 4096)
		done <- err
	}()
	p.wait(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	var b [1]byte
	if n, err := down.ReadAt(ctx, b[:], 4096); n != 1 || b[0] != 7 || err != nil {
		t.Fatalf("independent read: %d %x %v", n, b, err)
	}
	release()
	requireDiskIO(t, <-done)
}
