package artifact

import (
	"context"
	"errors"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

func TestMemoryCheckpointCleanupRetainsConcurrentFilePublication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	fixture := newMemoryCheckpointFixture(t)
	mem, err := memory.Create("cleanup-publication", localMemorySize)
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	copy(mem.Bytes(), checkpointPageBytes("uvxxxx"))
	fd, err := memorycheckpoint.ReadOnlyMemfd(mem.FD())
	if err != nil {
		t.Fatal(err)
	}
	descriptor := fixture.descriptor
	descriptor.CheckpointID, descriptor.MemoryID = "publishing", "memory-publishing"
	begin := make(chan struct{})
	var release sync.Once
	sink := snapshot.NewFileSink(fixture.directory, "sid", nil, false, nil)
	defer sink.Close()
	cfg, err := snapshot.MarshalConfig(&snapshot.Config{Version: 1, SandboxRef: fixture.eRef, FromRefs: []string{fixture.external}})
	if err != nil {
		t.Fatal(err)
	}
	source, err := snapshotfile.BuildLocalSource([]byte("{}"), []byte("{}"), cfg, memorycheckpoint.Descriptor{Version: memorycheckpoint.ObjectVersion, MemoryID: descriptor.MemoryID})
	if err != nil {
		t.Fatal(err)
	}
	fixture.ref, fixture.path, err = sink.AbsorbSnapshot(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	fixture.descriptor = memorycheckpoint.Descriptor{Version: memorycheckpoint.ObjectVersion, MemoryID: descriptor.MemoryID}
	holder := startMemoryHolderFixture(t, fixture.storage, fixture.directory, descriptor, fd, fixture.ref, fixture.eRef, begin)
	defer func() {
		release.Do(func() { close(begin) })
		if err := holder.Wait(ctx); err != nil {
			t.Error(err)
		}
	}()
	if err := mem.Close(); err != nil {
		t.Fatal(err)
	}

	// Resolve the current disk root after GC has read the retained memory
	// record without completion. The unified holder publishes the file before
	// GC evaluates its final collection set.
	// No sleeps or test-only product hooks are needed for this interleaving.
	disk, err := manifest.ParseRef(fixture.eRef)
	if err != nil {
		t.Fatal(err)
	}
	disk.Location = "after-memory"
	c := Checkpoint{Directory: fixture.directory, SandboxID: "sid", SandboxRef: disk.String(),
		Retain: []CheckpointSource{{SnapshotRef: fixture.ref, SandboxRef: fixture.eRef}},
		ResolveLocation: func(name string) (string, error) {
			if name != "after-memory" {
				t.Fatalf("unexpected location %q", name)
			}
			release.Do(func() { close(begin) })
			return fixture.directory, holder.Wait(ctx)
		}}
	if err := fixture.storage.CleanupCheckpoint(ctx, c); err != nil {
		t.Fatal(err)
	}
	record, err := holder.Store.Read(descriptor.MemoryID)
	if err != nil {
		t.Fatal(err)
	}
	if !record.Complete || record.Deleted {
		t.Fatalf("publication facts: %+v", record)
	}
	payload, err := manifest.ParseRef(record.LocalRef)
	if err != nil {
		t.Fatal(err)
	}
	path, err := c.RefLocations.ResolveFile(payload, fixture.directory)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("GC removed newly published retained payload: %v", err)
	}
	root := openLocalFixture(t, fixture)
	defer root.Close()
	assertMemoryPages(t, root.Memory, "DDZDZD", "uv\x00x\x00x")
}

func TestHolderGCRefusesSymlinkedBindingParents(t *testing.T) {
	for _, relative := range []string{".live", filepath.Join(".live", "binds")} {
		t.Run(filepath.Base(relative), func(t *testing.T) {
			directory, external := t.TempDir(), t.TempDir()
			owner, _ := resource.NewClientID()
			store, err := holder.NewStore(external)
			if err != nil {
				t.Fatal(err)
			}
			record := holder.Record{Version: holder.Version, ID: "external", Owner: owner, Origin: holder.Origin{Kind: "live", Ref: "live:external", Binding: "scope"}}
			if err := store.Create(record); err != nil {
				t.Fatal(err)
			}
			link := filepath.Join(directory, relative)
			if err := os.MkdirAll(filepath.Dir(link), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(external, link); err != nil {
				t.Fatal(err)
			}
			if _, _, err := planHolderDeletion(directory, &checkpointKeep{}); !errors.Is(err, holder.ErrConflict) {
				t.Fatalf("GC followed binding alias: %v", err)
			}
			got, err := store.Read(record.ID)
			if err != nil || got.Deleting || got.Deleted {
				t.Fatalf("external task mutated: %+v %v", got, err)
			}
		})
	}
}
