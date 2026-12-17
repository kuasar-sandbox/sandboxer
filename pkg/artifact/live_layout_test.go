package artifact

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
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
					src = layeredRewriteValues([]*rewriteValue{{payload: src}, {payload: raw}}, true)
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
