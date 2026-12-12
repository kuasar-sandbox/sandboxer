package artifact

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

// The name can be committed while the holder completion update is lost.
// Recovery must use the exact frozen epoch without volatile inputs.
func TestCheckpointDiskCompletionRecovery(t *testing.T) {
	for _, stale := range []bool{false, true} {
		name := "completion-lost"
		if stale {
			name = "stale-same-name"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			directory := t.TempDir()
			owner, err := diffstore.LockDirectory(directory)
			if err != nil {
				t.Fatal(err)
			}
			defer owner.Close()
			disk, err := diffstore.OpenDisk(filepath.Join(directory, "diffs", "root.diff"), nil, diffstore.DiffInit{CreateSize: 4 * 4096}, diffstore.WithCheckpoint("root", "base"))
			if err != nil {
				t.Fatal(err)
			}
			defer disk.Close()
			if err = disk.WaitMaterialized(ctx); err != nil {
				t.Fatal(err)
			}
			if stale {
				if err = disk.Checkpoint(ctx, "C1"); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = disk.WriteAt(bytes.Repeat([]byte{'c'}, 4096), 0); err != nil {
				t.Fatal(err)
			}
			frozen, err := disk.FreezeCheckpoint(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer frozen.ReleaseProducer()
			gid, _ := resource.NewClientID()
			producer, _ := resource.IdentifyProcess(os.Getpid())
			data, _ := checkpoint.Identify(frozen.Data)
			var dirty checkpoint.FileIdentity
			if frozen.Pages.File != nil {
				dirty, _ = checkpoint.Identify(frozen.Pages.File)
			}
			d := checkpoint.Disk{ID: checkpoint.DiskID(gid, "root"), Name: "root", Role: "overlay", Info: frozen.Info, Generation: frozen.Generation, Data: data, Dirty: dirty}
			g := checkpoint.Manifest{Version: 1, ID: gid, CheckpointID: "C1", Generation: sandboxfile.NewFrozenGeneration(), SandboxRef: "frozen-E", DirectoryIdentity: owner.Identity, Producer: producer, Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: "sid"}}, Disks: []checkpoint.Disk{d}}
			if err = checkpoint.Commit(directory, g); err != nil {
				t.Fatal(err)
			}
			frozen.Commit()
			fd, err := owner.Duplicate()
			if err != nil {
				t.Fatal(err)
			}
			defer fd.Close()
			storage, err := NewProcessStorageWithLocalAccess(nil, nil, nil, false)
			if err != nil {
				t.Fatal(err)
			}
			defer storage.Close()
			tasks, cleanup, err := storage.HolderCheckpointTasks(ctx, directory, gid, gid, "local", CheckpointInputs{Directory: fd, Disks: map[string]CheckpointDiskFiles{"root": {Data: frozen.Data, Lock: frozen.Lock, Dirty: frozen.Pages.File}}})
			if cleanup != nil {
				defer cleanup()
			}
			if stale {
				if !errors.Is(err, holder.ErrConflict) {
					t.Fatalf("stale named version accepted: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			top, _, err := tasks[0].Prepare(ctx)
			if err != nil {
				t.Fatal(err)
			}
			completion, fixed, err := tasks[0].Save(ctx, top, tasks[0].Record)
			if err != nil {
				t.Fatal(err)
			}
			fixed.Close()
			top.Close()
			cleanup()
			frozen.ReleaseProducer()
			owner.Close()
			fd.Close()
			store, _ := holder.NewStore(directory)
			before, err := store.Read(d.ID)
			if err != nil || before.Complete {
				t.Fatal("test did not lose completion", err)
			}
			recovered, closeRecovered, err := storage.HolderCheckpointTasks(ctx, directory, gid, gid, "local", CheckpointInputs{})
			if err != nil {
				t.Fatal(err)
			}
			defer closeRecovered()
			if len(recovered) != 1 || !recovered[0].Record.Complete || recovered[0].Record.LocalRef != completion.Ref {
				t.Fatal("exact completion not repaired")
			}
			view, err := storage.OpenCheckpointMember(ctx, directory, gid, "root")
			if err != nil {
				t.Fatal(err)
			}
			defer view.Close()
			page := make([]byte, 4096)
			if _, err = view.ReadAt(ctx, page, 0); err != nil || page[0] != 'c' {
				t.Fatalf("recovered bytes: %v", err)
			}
		})
	}
}
