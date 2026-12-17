package artifact

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tailzip"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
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

// Hold one extent on the first publisher. A cancellation or a different
// extent must not need that prefix to make progress.
type blockedPrefix struct {
	sparse.Source
	block   uint64
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (p *blockedPrefix) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	if off == p.block {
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
	return blockedOverlay(t, bytes.Repeat([]byte{7}, 8192), 0)
}

func blockedOverlay(t *testing.T, body []byte, block uint64) (*live.SwitchingSource, *blockedPrefix) {
	t.Helper()
	p := &blockedPrefix{Source: publishSource(t, body), block: block, entered: make(chan struct{}), release: make(chan struct{})}
	key := [32]byte{1}
	// Keep the upstream independent of the LivePlan under test.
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
		t.Fatal("no blocked lookup")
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

// The DIFF supplies page one. A capture blocked in the Live parent of
// page zero must not prevent independent demand for this local page.
func TestRaceIndependentCheckpointUpperDemand(t *testing.T) {
	for _, kind := range []string{"compact", "rewrite-root"} {
		t.Run(kind, func(t *testing.T) {
			ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
			defer stop()
			up, blocked := coldOverlay(t)
			release := sync.OnceFunc(func() { close(blocked.release) })
			defer release()
			storage, err := NewProcessStorage(plaintextRefConfig())
			requireDiskIO(t, err)
			t.Cleanup(func() { storage.Close() })
			p := &Publisher{live: newLivePublishTarget(), storage: storage}
			parent, err := p.registerFrozenSource(ctx, RoleOverlay, &liveFrozenSource{Source: up})
			requireDiskIO(t, err)
			f := newDiffCheckpointFixture(t)
			f.cp.Generation = sandboxfile.NewFrozenGeneration()
			base := &f.cfg.Boot.Root
			if kind == "compact" {
				f.cfg.Version = 2
				disk := &f.cfg.Boot.Disks[0]
				disk.PureBlock, disk.Base = true, parent
				for range config.MaxPortableLayerRefs {
					local := &liveFrozenSource{Source: publishSource(t, make([]byte, 4096))}
					lower, err := p.registerFrozenSource(ctx, RoleOverlay, local)
					requireDiskIO(t, err)
					disk.BaseFromRefs = append(disk.BaseFromRefs, lower)
				}
				f.cp.Disks[0].DiffID = "upper"
				base = &disk.PortableRootConfig
			} else {
				f.cfg.Boot.Root.Base = parent
				f.cp.Root.DiffID = "upper"
			}
			requireDiskIO(t, f.cfg.Validate())
			w, err := diffstore.Create(filepath.Join(f.dir, "diffs", "upper.diff"), diffstore.Options{
				DiffID: "upper", BaseID: DiffCheckpointBaseID(*base), LogicalSize: 8192,
			})
			requireDiskIO(t, err)
			t.Cleanup(func() { w.Close() })
			_, err = w.WriteAt(bytes.Repeat([]byte{9}, 4096), 4096)
			requireDiskIO(t, err)
			requireDiskIO(t, w.Checkpoint(ctx, f.cp.CheckpointID))
			scope := publishScope{relativeDir: f.dir}
			root, closePins, err := p.materializeCheckpointRoot(ctx, scope, &sandboxfile.Root{Portable: f.cfg, Checkpoint: f.cp})
			requireDiskIO(t, err)
			t.Cleanup(func() {
				root.Close()
				closePins()
			})
			var src sparse.Source
			if kind == "compact" {
				disk := root.Portable.Boot.Disks[0]
				if len(disk.BaseFromRefs) != 0 {
					t.Fatal("expected one compacted layer")
				}
				full, _, err := p.open(ctx, disk.Base, scope)
				requireDiskIO(t, err)
				t.Cleanup(func() { full.Close() })
				src = full
			} else {
				src = layeredRewriteValues([]*rewriteValue{{payload: root.Payload}, {payload: up}})
			}
			checkIndependentDemand(t, RoleOverlay, src, blocked, 4096, 9, release)
			var b [1]byte
			if n, err := src.ReadAt(ctx, b[:], 0); n != 1 || b[0] != 7 || err != nil {
				t.Fatalf("inherited data: %d %x %v", n, b, err)
			}
		})
	}
}

func TestRaceIndependentLivePlanDemand(t *testing.T) {
	for _, kind := range []string{"overlay", "borrow", "zip", "rebuilt", "erofs", "image", "layered"} {
		t.Run(kind, func(t *testing.T) {
			body := bytes.Repeat([]byte{7}, 8192)
			var block uint64
			if kind == "erofs" || kind == "image" {
				block = 4096
				clear(body[:4096])
				binary.LittleEndian.PutUint32(body[1024:], 0xe0f5e1e2)
				body[1024+12] = 12
				binary.LittleEndian.PutUint32(body[1024+36:], 2)
			}
			up, p := blockedOverlay(t, body, block)
			release := sync.OnceFunc(func() { close(p.release) })
			defer release()
			var src sparse.Source = up
			role := RoleOverlay
			off, want := uint64(4096), byte(7)
			switch kind {
			case "borrow":
				b, err := up.Borrow()
				requireDiskIO(t, err)
				t.Cleanup(func() { b.Close() })
				src = b
			case "layered":
				src = layeredRewriteValues([]*rewriteValue{{payload: up}, {payload: &liveFrozenSource{Source: publishSource(t, body)}}})
			case "zip", "rebuilt", "erofs", "image":
				cfg, portable := publishPortable(t, "")
				var image []byte
				if block != 0 {
					portable.Boot.Root.Overlay = &config.PortableOverlayConfig{}
					var err error
					cfg, err = config.MarshalPortableSandboxConfig(portable)
					requireDiskIO(t, err)
					image = []byte("{}")
				}
				ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
				defer cancel()
				original, err := sandboxfile.BuildSourceContext(ctx, up, image, cfg)
				requireDiskIO(t, err)
				role, off, want = RoleSandbox, up.Size(), 'P'
				src = original
				if kind != "zip" {
					root, err := sandboxfile.Open(ctx, borrowSource(original))
					requireDiskIO(t, err)
					t.Cleanup(func() { root.Close() })
					if kind == "image" {
						flat, err := sandboxfile.OpenEROFSArtifact(ctx, root.Payload)
						requireDiskIO(t, err)
						t.Cleanup(func() { flat.Close() })
						src, role = flat.FullStream, RoleImage
					} else {
						src, err = sandboxfile.BuildSourceContext(ctx, root.Payload, root.ImageConfig, cfg)
						requireDiskIO(t, err)
					}
				}
			}
			checkIndependentDemand(t, role, src, p, off, want, release)
		})
	}
}
func checkIndependentDemand(t *testing.T, role LogicalRole, src sparse.Source, p *blockedPrefix, off uint64, want byte, release func()) {
	t.Helper()
	owner := newLivePublishTarget()
	plan := &LivePlan{owner: owner}
	t.Cleanup(func() { plan.Close() })
	ref, err := owner.put(t.Context(), role, src, liveIdentity{Anchor: "second"})
	requireDiskIO(t, err)
	key := [32]byte{2}
	server, err := plan.Server(key, 1)
	requireDiskIO(t, err)
	down := layoutSession(t, server, key, ref)
	done := make(chan error, 1)
	go func() {
		_, err := down.RunAtContext(live.Background(t.Context()), p.block, 4096)
		done <- err
	}()
	p.wait(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	var b [1]byte
	if n, err := down.ReadAt(ctx, b[:], off); n != 1 || b[0] != want || err != nil {
		t.Fatalf("independent read: %d %x %v", n, b, err)
	}
	release()
	requireDiskIO(t, <-done)
}
