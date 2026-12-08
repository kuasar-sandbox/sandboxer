package artifact

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
)

func TestLiveOwnerSharedReceiveAndOfflineReopen(t *testing.T) {
	for _, mode := range []string{"local", "bundle"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
			storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
			if err != nil {
				t.Fatal(err)
			}
			defer storage.Close()
			ref, _ := manifest.NewLiveRef(manifest.LiveLocator{SandboxID: "upstream", CheckpointID: "frozen", ArtifactID: "overlay/generation"})
			payload := bytes.Repeat([]byte{0x5a}, 4<<20)
			source, _ := sparse.NewSource(bytes.NewReader(payload), uint64(len(payload)), nil)
			var opens, connections atomic.Int64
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
					connections.Add(1)
					go server.ServeConn(ctx, conn)
				}
			}()
			endpoint, _ := live.ParseEndpoint("tcp:" + listener.Addr().String())
			opts := LiveOptions{Directory: t.TempDir(), Owner: "receiver", Mode: mode, EnableCheckpoint: true, Inputs: []live.Input{{Endpoint: endpoint}, {Source: "alias", Endpoint: endpoint}}}
			owner, err := storage.NewLiveOwner(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			// Saturate the disk workers before opening the first foreground reader.
			owner.workers <- struct{}{}
			owner.workers <- struct{}{}
			first, _, err := owner.Open(ctx, ref, "")
			if err != nil {
				t.Fatal(err)
			}
			alias := ref
			alias.Source = "alias"
			second, _, err := owner.Open(ctx, alias, "")
			if err != nil {
				t.Fatal(err)
			}
			var b [32]byte
			if _, err := second.ReadAt(ctx, b[:], 0); err != nil || !bytes.Equal(b[:], payload[:32]) {
				t.Fatalf("foreground was blocked by receiver queue: %x %v", b, err)
			}
			first.Close()
			if err := owner.Seal(ctx, t.TempDir()); err != nil {
				t.Fatal(err)
			}
			holderReader, err := storage.OpenLiveCheckpoint(ctx, opts.Directory)
			if err != nil {
				t.Fatal(err)
			}
			held, _, err := holderReader.Open(ctx, ref, "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := held.ReadAt(ctx, b[:], 512); err != nil || !bytes.Equal(b[:], payload[:32]) {
				t.Fatalf("pending holder read: %x %v", b, err)
			}
			<-owner.workers
			<-owner.workers
			if err := owner.Wait(ctx); err != nil {
				t.Fatal(err)
			}
			if connections.Load() != 1 || opens.Load() != 1 {
				t.Fatalf("aliases created extra owners: connections=%d opens=%d", connections.Load(), opens.Load())
			}
			second.Close()
			closed := make(chan error, 1)
			go func() { closed <- owner.Close() }()
			select {
			case err := <-closed:
				t.Fatalf("holder closed with a live dependency: %v", err)
			default:
			}
			if _, err := held.ReadAt(ctx, b[:], 2048); err != nil {
				t.Fatalf("new holder read after local switch: %v", err)
			}
			held.Close()
			holderReader.Close()
			select {
			case err := <-closed:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err := owner.Close(); err != nil {
				t.Fatal(err)
			}
			// Retain an endpoint which would work if incorrectly dialled. Completion
			// records, not endpoint reachability, must satisfy this open.
			reopened, err := storage.NewLiveOwner(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			local, _, err := reopened.Open(ctx, ref, "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := local.ReadAt(ctx, b[:], uint64(len(payload)-len(b))); err != nil || !bytes.Equal(b[:], payload[:32]) {
				t.Fatalf("offline cold bytes: %x %v", b, err)
			}
			local.Close()
			if connections.Load() != 1 {
				t.Fatal("local completion dialled upstream")
			}
			if err := reopened.Close(); err != nil {
				t.Fatal(err)
			}
			if mode == "bundle" {
				withoutInputs := opts
				withoutInputs.Inputs = nil
				o, err := storage.NewLiveOwner(ctx, withoutInputs)
				if err != nil {
					t.Fatal(err)
				}
				constrained := ref
				constrained.DigestScheme = "digest"
				constrained.Digest = strings.Repeat("a", 64)
				if stream, _, err := o.Open(ctx, constrained, ""); err == nil {
					stream.Close()
					t.Fatal("missing digest evidence was silently filled")
				}
				o.Close()
			}
			// A missing committed carrier is an explicit error, never a redownload.
			for _, e := range reopened.record.Entries {
				r, _ := manifest.ParseRef(e.Received.LocalRef)
				if err := os.Remove(filepath.Join(reopened.directory, r.Path)); err != nil {
					t.Fatal(err)
				}
			}
			o, err := storage.NewLiveOwner(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			if stream, _, err := o.Open(ctx, ref, ""); err == nil {
				stream.Close()
				t.Fatal("missing completed carrier was redownloaded")
			}
			o.Close()
			if connections.Load() != 1 {
				t.Fatal("unproven reuse contacted upstream")
			}
		})
	}
}
