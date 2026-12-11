package artifact

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

func TestHolderLiveFixedBatchOfflineReuseAndCreationCompetition(t *testing.T) {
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
			var refs []string
			objects := map[string]live.OpenArtifact{}
			for _, id := range []string{"overlay/A", "overlay/B"} {
				ref, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: id})
				refs = append(refs, ref.String())
				data := bytes.Repeat([]byte(id), 4096)
				source, err := sparse.NewSource(bytes.NewReader(data), uint64(len(data)), nil)
				if err != nil {
					t.Fatal(err)
				}
				objects[ref.String()] = func(context.Context) (*live.Artifact, error) {
					return &live.Artifact{Metadata: live.Metadata{Ref: ref.String(), Role: "overlay", Entry: "overlay", Size: source.Size(), PayloadSize: source.Size()}, Source: source, Close: func() error { return nil }}, nil
				}
			}
			server, err := live.NewServer(key, objects, 4)
			if err != nil {
				t.Fatal(err)
			}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			var connections atomic.Int32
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
			endpoint, err := live.ParseEndpoint("tcp:" + listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			input := live.Input{Endpoint: endpoint}
			directory := t.TempDir()
			owner, _ := resource.NewClientID()
			// Repeated exact refs are part of the same fixed object, not another task.
			tasks, upstream, err := storage.HolderLiveTasks(ctx, directory, owner, mode, input, append(refs, refs[0]), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer upstream.Close()
			if len(tasks) != 2 {
				t.Fatal("fixed manifest was not deduplicated")
			}
			store, err := holder.NewStore(directory)
			if err != nil {
				t.Fatal(err)
			}
			runtime, err := holder.NewRuntime(store, owner, tasks, false)
			if err != nil {
				t.Fatal(err)
			}
			contender, _ := resource.NewClientID()
			competing, sources, err := storage.HolderLiveTasks(ctx, directory, contender, mode, input, refs, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = holder.NewRuntime(store, contender, competing, false); !errors.Is(err, holder.ErrInUse) {
				t.Fatalf("duplicate writer: %v", err)
			}
			sources.Close()
			if connections.Load() != 0 {
				t.Fatal("creation competition consumed upstream protocol")
			}
			// Foreground reads before Run do not need a background worker token.
			if err = runtime.PrepareListener(); err != nil {
				t.Fatal(err)
			}
			if err = runtime.PublishProvider(); err != nil {
				t.Fatal(err)
			}
			var readers []*holder.Source
			for _, task := range tasks {
				source, err := holder.Open(ctx, store, task.Record.ID, task.Local)
				if err != nil {
					_, _, detail := runtime.Open(ctx, task.Record.ID)
					t.Fatalf("open: %v; source: %v", err, detail)
				}
				readers = append(readers, source)
				b := make([]byte, 9)
				if _, err = source.ReadAt(ctx, b, 0); err != nil || string(b[:8]) != "overlay/" {
					t.Fatalf("foreground read %q: %v", b, err)
				}
			}
			done := make(chan error, 1)
			go func() { done <- runtime.Run() }()
			select {
			case err = <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			upstream.Close()
			for _, source := range readers {
				b := make([]byte, 9)
				if _, err = source.ReadAt(ctx, b, 100); err != nil {
					t.Fatal(err)
				}
				source.Close()
			}
			if connections.Load() != 1 {
				t.Fatalf("one fixed batch used %d connections", connections.Load())
			}
			localTasks, unused, err := storage.HolderLiveTasks(ctx, directory, contender, mode, input, refs, nil)
			if err != nil {
				t.Fatal(err)
			}
			if unused != nil {
				unused.Close()
				t.Fatal("completed batch acquired upstream")
			}
			reused, err := holder.NewRuntime(store, contender, localTasks, false)
			if err != nil {
				t.Fatal(err)
			}
			if reused.Pending != 0 || reused.Local != 2 {
				t.Fatal("failed local reuse")
			}
			if err = reused.Run(); err != nil {
				t.Fatal(err)
			}
			r, err := store.Read(tasks[0].Record.ID)
			if err != nil {
				t.Fatal(err)
			}
			fileRef, err := manifest.ParseRef(r.LocalRef)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.Remove(filepath.Join(directory, fileRef.Path)); err != nil {
				t.Fatal(err)
			}
			if _, err = holder.NewRuntime(store, contender, localTasks, false); err == nil {
				t.Fatal("missing completed file silently re-downloaded")
			}
			if connections.Load() != 1 {
				t.Fatal("reuse or missing file contacted upstream")
			}
		})
	}
}
