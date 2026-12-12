package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

func TestHolderMemoryBothCarriersPreserveSparseViewAndShortDescriptor(t *testing.T) {
	testHolderMemoryCarriers(t, false)
}
func TestVersionedHolderMemoryBothCarriersPreserveProjection(t *testing.T) {
	testHolderMemoryCarriers(t, true)
}
func testHolderMemoryCarriers(t *testing.T, versioned bool) {
	for _, mode := range []string{"local", "bundle"} {
		for _, working := range []bool{false, true} {
			if versioned && working {
				continue
			}
			t.Run(mode+"/working="+map[bool]string{false: "false", true: "true"}[working], func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				directory := t.TempDir()
				owner, err := resource.NewClientID()
				if err != nil {
					t.Fatal(err)
				}
				cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
				storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
				if err != nil {
					t.Fatal(err)
				}
				defer storage.Close()
				mem, err := memory.Create("holder-test", 4*4096)
				if err != nil {
					t.Fatal(err)
				}
				defer mem.Close()
				copy(mem.Bytes(), checkpointPageBytes("abcd"))
				fd, err := memorycheckpoint.ReadOnlyMemfd(mem.FD())
				if err != nil {
					t.Fatal(err)
				}
				defer fd.Close()
				// Page 0: M/D/R -> Data; page 1: R without M -> Zero;
				// page 2: D without M -> Hole; page 3: clean M -> W-only Data.
				view := &memory.CaptureView{Size: 4 * 4096, Materialized: []byte{0b1001}, Dirty: []byte{0b0101}, Released: []byte{0b0011}}
				encoded, err := memorycheckpoint.EncodeMap(view)
				if err != nil {
					t.Fatal(err)
				}
				sink := snapshot.NewFileSink(directory, owner, nil, false, nil)
				defer sink.Close()
				mapRef, _, err := sink.AbsorbImageSource(ctx, sparse.Dense(bytes.NewReader(encoded), uint64(len(encoded))))
				if err != nil {
					t.Fatal(err)
				}
				d := memorycheckpoint.Descriptor{Version: 1, MemoryID: "capture-memory", CheckpointID: "capture", Size: view.Size, MapRef: mapRef, WorkingSet: working}
				short := memorycheckpoint.Descriptor{Version: memorycheckpoint.ObjectVersion, MemoryID: d.MemoryID}
				cfgBytes, err := snapshot.MarshalConfig(&snapshot.Config{Version: 1, SandboxRef: "manifest://" + strings.Repeat("a", 64)})
				if err != nil {
					t.Fatal(err)
				}
				snapshotSource, err := snapshotfile.BuildLocalSource([]byte("{}"), []byte("{}"), cfgBytes, short)
				if err != nil {
					t.Fatal(err)
				}
				snapshotRef, _, err := sink.AbsorbSnapshot(ctx, snapshotSource)
				if err != nil {
					t.Fatal(err)
				}
				if versioned {
					err = memorycheckpoint.CommitVersionedManagedObject(directory, owner, d, fd, snapshotRef, "manifest://"+strings.Repeat("a", 64), "", "", nil, memorycheckpoint.CaptureIdentity{})
				} else {
					err = memorycheckpoint.CommitObject(directory, owner, d, fd, snapshotRef, "manifest://"+strings.Repeat("a", 64))
				}
				if err != nil {
					t.Fatal(err)
				}
				task, err := storage.HolderMemoryTask(directory, owner, d.MemoryID, mode, fd)
				if err != nil {
					t.Fatal(err)
				}
				prepare := task.Prepare
				recordsDir := filepath.Join(directory, ".holder")
				if os.Geteuid() != 0 {
					// An equivalent metadata publication must not rewrite its
					// record or dispose of the sole inherited memfd on ENOSPC/
					// permission failure. The producer drops its copy below.
					task.Prepare = func(ctx context.Context) (fetch.Stream, holder.Metadata, error) {
						stream, m, err := prepare(ctx)
						if err == nil {
							err = os.Chmod(recordsDir, 0500)
						}
						return stream, m, err
					}
					defer os.Chmod(recordsDir, 0700)
				}
				save := task.Save
				entered, proceed := make(chan struct{}), make(chan struct{})
				task.Save = func(ctx context.Context, s sparse.Source, r holder.Record) (holder.Completion, fetch.Stream, error) {
					close(entered)
					select {
					case <-ctx.Done():
						return holder.Completion{}, nil, ctx.Err()
					case <-proceed:
					}
					return save(ctx, s, r)
				}
				store, err := holder.NewStore(directory)
				if err != nil {
					t.Fatal(err)
				}
				runtime, err := holder.NewRuntime(store, owner, []holder.Task{task}, false)
				if err != nil {
					t.Fatal(err)
				}
				if err = runtime.PrepareListener(); err != nil {
					t.Fatal(err)
				}
				if err = runtime.PublishProvider(); err != nil {
					t.Fatal(err)
				}
				guard, _, err := store.Protect(d.MemoryID)
				if err != nil {
					t.Fatal(err)
				}
				guard.Close()
				if err = mem.Close(); err != nil {
					t.Fatal(err)
				}
				done := make(chan error, 1)
				go func() { done <- runtime.Run() }()
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				source, err := holder.Open(ctx, store, d.MemoryID, task.Local)
				if err != nil {
					t.Fatal(err)
				}
				defer source.Close()
				expected := []sparse.RunKind{sparse.Data, sparse.Zero, sparse.Hole, sparse.Hole}
				if working {
					expected[3] = sparse.Data
				}
				check := func() {
					t.Helper()
					for i, kind := range expected {
						run, err := source.RunAt(uint64(i*4096), 4096)
						if err != nil || run.Kind() != kind {
							t.Fatalf("page %d kind=%v err=%v", i, run, err)
						}
						page := make([]byte, 4096)
						if _, err = run.ReadAt(ctx, page, 0); err != nil {
							t.Fatal(err)
						}
						value := byte(0)
						if kind == sparse.Data {
							value = byte('a' + i)
						}
						if !bytes.Equal(page, bytes.Repeat([]byte{value}, 4096)) {
							t.Fatalf("page %d changed", i)
						}
					}
				}
				check()
				if err := os.Chmod(recordsDir, 0700); err != nil {
					t.Fatal(err)
				}
				close(proceed)
				select {
				case err = <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				check()
				source.Close()
				resolved, err := memorycheckpoint.ResolveDescriptor(directory, short)
				if err != nil || resolved.Size != d.Size || resolved.MapRef != d.MapRef || resolved.WorkingSet != working {
					t.Fatalf("wrong object descriptor %+v %v", resolved, err)
				}
				body, _ := json.Marshal(short)
				if strings.Contains(string(body), "size") || strings.Contains(string(body), "map_ref") {
					t.Fatal("S duplicated object metadata")
				}
				// The completed record is usable with the source memfd already closed.
				local, err := holder.Open(ctx, store, d.MemoryID, task.Local)
				if err != nil {
					t.Fatal(err)
				}
				local.Close()
				object, _, err := memorycheckpoint.ReadObject(directory, d.MemoryID)
				if err != nil {
					t.Fatal(err)
				}
				other, err := memory.Create("wrong-source", 4*4096)
				if err != nil {
					t.Fatal(err)
				}
				defer other.Close()
				wrong, err := memorycheckpoint.ReadOnlyMemfd(other.FD())
				if err != nil {
					t.Fatal(err)
				}
				defer wrong.Close()
				if err = memorycheckpoint.ValidateInherited(wrong, object); !errors.Is(err, holder.ErrConflict) {
					t.Fatalf("accepted different memfd: %v", err)
				}
			})
		}
	}
}
