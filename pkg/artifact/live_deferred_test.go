package artifact

import (
	"bytes"
	"context"
	"net"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
)

func TestLiveColdLayerDoesNotBlockSealAndHolderPromotesItsMetadata(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	key := [32]byte{0x52}
	storage, err := NewProcessStorageWithCustomerKey(nil, func() ([32]byte, error) { return key, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	ref, _ := manifest.NewLiveRef(manifest.LiveLocator{SandboxID: "A", CheckpointID: "cold", ArtifactID: "overlay/generation"})
	data := bytes.Repeat([]byte{0x53}, 1<<20)
	source, _ := sparse.NewSource(bytes.NewReader(data), uint64(len(data)), nil)
	var opens atomic.Int64
	server, err := live.NewServer(key, map[string]live.OpenArtifact{ref.String(): func(context.Context) (*live.Artifact, error) {
		opens.Add(1)
		return &live.Artifact{Metadata: live.Metadata{Ref: ref.String(), Role: "overlay", Entry: "overlay", Size: source.Size(), PayloadSize: source.Size()}, Source: source, Close: func() error { return nil }}, nil
	}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go server.ServeConn(ctx, conn)
		}
	}()
	endpoint, _ := live.ParseEndpoint("tcp:" + listener.Addr().String())
	owner, err := storage.NewLiveOwner(ctx, LiveOptions{Directory: t.TempDir(), Owner: "B", EnableCheckpoint: true, Inputs: []live.Input{{Endpoint: endpoint}}})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	unblock := blockLiveHolderWrites(t, owner, ref.String())
	defer unblock()
	defer cleanupLiveHolder(t, owner)
	access := storage.WithLiveOwner(owner)
	layer, err := access.OpenStreamWithLocations(WithDeferredLiveDisk(ctx, int64(len(data))), "", ref, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer layer.Close()

	sealCtx, stop := context.WithTimeout(ctx, time.Second)
	err = owner.Seal(sealCtx, t.TempDir())
	stop()
	if err != nil {
		t.Fatalf("Seal waited for cold metadata: %v", err)
	}

	borrowed, err := storage.OpenLiveCheckpoint(ctx, filepath.Dir(owner.directory))
	if err != nil {
		t.Fatal(err)
	}
	defer borrowed.Close()
	stream, scoped, err := storage.WithLiveOwner(borrowed).OpenLive(ctx, ref)
	if err != nil {
		borrowed.Close()
		t.Fatal(err)
	}
	defer stream.Close()
	var b [1]byte
	if _, err := stream.ReadAt(ctx, b[:], 700001); err != nil || b[0] != 0x53 {
		t.Fatalf("foreground cannot promote queued metadata: %x %v", b, err)
	}
	if _, err := scoped.liveIdentityFor(ref); err != nil {
		t.Fatal(err)
	}
	stream.Close()
	borrowed.Close()
	unblock()
	if err := owner.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if opens.Load() != 1 {
		t.Fatalf("receiving registered %d times", opens.Load())
	}
	if _, err := layer.ReadAt(ctx, b[:], 900001); err != nil || b[0] != 0x53 {
		t.Fatalf("cold local read: %x %v", b, err)
	}
	t.Run("shorter disk lower", func(t *testing.T) {
		capacity := int64(len(data) + 4096)
		short, err := access.OpenStreamWithLocations(WithDeferredLiveDisk(ctx, capacity), "", ref, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer short.Close()
		var tail [2]byte
		if n, err := short.ReadAt(ctx, tail[:], uint64(len(data)-1)); err != nil || n != len(tail) || tail != [2]byte{0x53, 0} {
			t.Fatalf("read across lower EOF: n=%d bytes=%x err=%v", n, tail, err)
		}
		hole, err := short.RunAt(uint64(len(data)), 4096)
		if err != nil {
			t.Fatal(err)
		}
		if hole.Kind() != sparse.Hole || hole.Offset() != uint64(len(data)) || hole.End() != uint64(capacity) {
			t.Fatalf("lower tail must fall through: kind=%v range=[%d,%d)", hole.Kind(), hole.Offset(), hole.End())
		}
	})
	t.Run("oversized disk lower", func(t *testing.T) {
		tooBig, err := access.OpenStreamWithLocations(WithDeferredLiveDisk(ctx, int64(len(data)-1)), "", ref, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tooBig.Close()
		var first [1]byte
		if n, err := tooBig.ReadAt(ctx, first[:], 0); err == nil || n != 0 {
			t.Fatalf("oversized cold lower exposed bytes: n=%d err=%v", n, err)
		}
	})
	wrong, err := access.DeferLiveLayer(ctx, ref, uint64(len(data)+1), func(ctx context.Context) (fetch.Stream, error) {
		stream, _, err := access.OpenLive(ctx, ref)
		return stream, err
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wrong.ReadAt(ctx, b[:], 0); err == nil {
		t.Fatal("cold capacity mismatch exposed bytes")
	}
	wrong.Close()
}
