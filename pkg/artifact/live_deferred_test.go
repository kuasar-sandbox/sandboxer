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
	for range cap(owner.metadataWorkers) {
		owner.metadataWorkers <- struct{}{}
	}
	for range cap(owner.workers) {
		owner.workers <- struct{}{}
	}
	access := storage.WithLiveOwner(owner)
	layer, err := access.OpenStreamWithLocations(WithDeferredLiveDisk(ctx, int64(len(data))), "", ref, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer layer.Close()
	if opens.Load() != 0 {
		t.Fatal("cold declaration registered synchronously")
	}
	sealCtx, stop := context.WithTimeout(ctx, time.Second)
	err = owner.Seal(sealCtx, t.TempDir())
	stop()
	if err != nil {
		t.Fatalf("Seal waited for cold metadata: %v", err)
	}
	if opens.Load() != 0 {
		t.Fatal("Seal registered a queued cold layer")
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
	for range cap(owner.metadataWorkers) {
		<-owner.metadataWorkers
	}
	for range cap(owner.workers) {
		<-owner.workers
	}
	if err := owner.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if opens.Load() != 1 {
		t.Fatalf("receiving registered %d times", opens.Load())
	}
	if _, err := layer.ReadAt(ctx, b[:], 900001); err != nil || b[0] != 0x53 {
		t.Fatalf("cold local read: %x %v", b, err)
	}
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
