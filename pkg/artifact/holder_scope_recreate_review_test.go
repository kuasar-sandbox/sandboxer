package artifact

import (
	"bytes"
	"context"
	"errors"
	"net"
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

func TestExplicitLiveRecreationAfterSiblingAuthenticatesScope(t *testing.T) {
	for _, changedScope := range []bool{false, true} {
		t.Run(map[bool]string{false: "same-scope", true: "changed-scope"}[changedScope], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
			storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
			if err != nil {
				t.Fatal(err)
			}
			defer storage.Close()
			objects := map[string]live.OpenArtifact{}
			var refs []string
			for _, id := range []string{"A", "B"} {
				ref, err := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/" + id})
				if err != nil {
					t.Fatal(err)
				}
				refs = append(refs, ref.String())
				data := bytes.Repeat([]byte(id), 8192)
				objects[ref.String()] = func(context.Context) (*live.Artifact, error) {
					raw, err := sparse.NewSource(bytes.NewReader(data), uint64(len(data)), nil)
					if err != nil {
						return nil, err
					}
					return &live.Artifact{Metadata: live.Metadata{Ref: ref.String(), Role: "overlay", Entry: "overlay", Size: uint64(len(data)), PayloadSize: uint64(len(data))}, Source: raw, Close: func() error { return nil }}, nil
				}
			}
			server, err := live.NewServer(key, objects, 4)
			if err != nil {
				t.Fatal(err)
			}
			var current atomic.Pointer[live.Server]
			current.Store(server)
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
					go current.Load().ServeConn(ctx, conn)
				}
			}()
			endpoint, err := live.ParseEndpoint("tcp:" + listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			input := live.Input{Endpoint: endpoint}
			directory := t.TempDir()
			store, err := holder.NewStore(directory)
			if err != nil {
				t.Fatal(err)
			}
			owner, _ := resource.NewClientID()
			tasks, sources, err := storage.HolderLiveTasks(ctx, directory, owner, "local", input, refs, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer sources.Close()
			runtime, err := holder.NewRuntime(store, owner, tasks, false)
			if err != nil {
				t.Fatal(err)
			}
			defer runtime.AbortStartup()
			binding, err := store.Binding("", "", liveKeyID(key), false)
			if err != nil {
				t.Fatal(err)
			}
			aRef, _ := manifest.ParseRef(refs[0])
			bRef, _ := manifest.ParseRef(refs[1])
			aID, bID := liveObjectKey(binding.ID, aRef), liveObjectKey(binding.ID, bRef)
			if err = store.MarkDeleting(aID, false); err != nil {
				t.Fatal(err)
			}
			if err = runtime.Run(); err != nil {
				t.Fatal(err)
			}
			sources.Close()
			a, err := store.Read(aID)
			if err != nil || !a.Deleted || a.Origin.Scope != "" {
				t.Fatalf("A was not deleted before auth: %+v %v", a, err)
			}
			b, err := store.Read(bID)
			if err != nil || !b.Complete || b.Origin.Scope == "" {
				t.Fatalf("B did not authenticate: %+v %v", b, err)
			}
			if changedScope {
				changedObjects := make(map[string]live.OpenArtifact, len(objects)+1)
				for ref, open := range objects {
					changedObjects[ref] = open
				}
				extra, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/C"})
				changedObjects[extra.String()] = objects[refs[1]]
				replacement, err := live.NewServer(key, changedObjects, 4)
				if err != nil {
					t.Fatal(err)
				}
				current.Store(replacement)
			}
			fresh, _ := resource.NewClientID()
			recreated, upstream, err := storage.HolderLiveTasks(ctx, directory, fresh, "local", input, refs[:1], nil)
			if err != nil {
				t.Fatal(err)
			}
			defer upstream.Close()
			if _, err = holder.NewRuntime(store, fresh, recreated, false); !errors.Is(err, holder.ErrDeleted) {
				t.Fatalf("automatic recreation did not respect tombstone: %v", err)
			}
			altered := append([]holder.Task(nil), recreated...)
			altered[0].Record.Origin.Endpoint = "tcp:127.0.0.1:1"
			if _, err = holder.NewRuntime(store, fresh, altered, true); !errors.Is(err, holder.ErrConflict) {
				t.Fatalf("explicit recreation accepted changed origin: %v", err)
			}
			next, err := holder.NewRuntime(store, fresh, recreated, true)
			if err != nil {
				t.Fatalf("explicit recreation rejected original empty scope: %v", err)
			}
			defer next.AbortStartup()
			err = next.Run()
			a, readErr := store.Read(aID)
			if changedScope {
				if !errors.Is(err, live.ErrScopeChanged) || readErr != nil || a.Complete || a.Origin.Scope != "" {
					t.Fatalf("recreation accepted unauthenticated scope: %+v %v %v", a, err, readErr)
				}
				return
			}
			if err != nil || readErr != nil || !a.Complete || a.Deleting || a.Owner != fresh || a.Origin.Scope != b.Origin.Scope {
				t.Fatalf("recreation did not persist authenticated scope: %+v %v %v", a, err, readErr)
			}
			local, err := holder.Open(ctx, store, aID, storage.HolderLocal(directory))
			if err != nil {
				t.Fatal(err)
			}
			defer local.Close()
			data := make([]byte, 32)
			if n, err := local.ReadAt(ctx, data, 4096); err != nil || n != len(data) || !bytes.Equal(data, bytes.Repeat([]byte("A"), 32)) {
				t.Fatalf("recreated A unreadable: %q %d %v", data, n, err)
			}
		})
	}
}
