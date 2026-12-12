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

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

func TestCheckpointGroupKeepsWholePredecessorUntilAllLocal(t *testing.T) {
	for _, blocked := range []string{"memory", "disk"} {
		t.Run(blocked, func(t *testing.T) {
			ctx := context.Background()
			f := newDiffCheckpointFixture(t)
			storage, err := NewProcessStorageWithLocalAccess(nil, nil, nil, false)
			if err != nil {
				t.Fatal(err)
			}
			defer storage.Close()
			gid, _ := resource.NewClientID()
			producer, _ := resource.IdentifyProcess(os.Getpid())
			cp := *f.cp
			cp.Version = 3
			cp.CheckpointID = "C2"
			cp.Generation = sandboxfile.NewFrozenGeneration()
			cp.Holder = gid
			g := checkpoint.Manifest{Version: 1, ID: gid, CheckpointID: cp.CheckpointID, Generation: cp.Generation, DirectoryIdentity: f.owner.Identity, Producer: producer, Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: "sid"}}, Parents: []checkpoint.Parent{{SandboxRef: f.ref}}}
			for i, s := range f.stores {
				data, lock, err := s.FreezeWriter(ctx)
				if err != nil {
					t.Fatal(err)
				}
				generation, err := s.FrozenCheckpointGeneration()
				if err != nil {
					t.Fatal(err)
				}
				identity, _ := checkpoint.Identify(data)
				info := s.Info()
				data.Close()
				lock.Close()
				if err = s.ThawWriter(); err != nil {
					t.Fatal(err)
				}
				name := "root"
				if i > 0 {
					name = f.cfg.Boot.Disks[i-1].Name
				}
				g.Disks = append(g.Disks, checkpoint.Disk{ID: checkpoint.DiskID(gid, info.DiffID), Name: name, Role: "overlay", Info: info, Data: identity, Generation: generation})
				if err = s.Checkpoint(ctx, "C2"); err != nil {
					t.Fatal(err)
				}
			}
			sink := snapshot.NewFileSink(f.dir, "sid", nil, false, nil)
			defer sink.Close()
			es, err := sandboxfile.BuildCheckpointSource(ctx, f.cfg, &cp)
			if err != nil {
				t.Fatal(err)
			}
			eref, epath, err := sink.AbsorbSandbox(ctx, es)
			if err != nil {
				t.Fatal(err)
			}
			g.SandboxRef = eref
			mem, err := memory.Create("group-memory", 4096)
			if err != nil {
				t.Fatal(err)
			}
			defer mem.Close()
			mem.Bytes()[0] = 'm'
			fd, err := memorycheckpoint.ReadOnlyMemfd(mem.FD())
			if err != nil {
				t.Fatal(err)
			}
			defer fd.Close()
			bits, err := memorycheckpoint.EncodeMap(&memory.CaptureView{Size: 4096, Materialized: []byte{1}, Dirty: []byte{1}, Released: []byte{0}})
			if err != nil {
				t.Fatal(err)
			}
			mapref, _, err := sink.AbsorbImageSource(ctx, sparse.Dense(bytes.NewReader(bits), uint64(len(bits))))
			if err != nil {
				t.Fatal(err)
			}
			d := memorycheckpoint.Descriptor{Version: 1, MemoryID: "memory-C2", CheckpointID: "C2", Size: 4096, MapRef: mapref}
			cfg, err := snapshot.MarshalConfig(&snapshot.Config{Version: 1, SandboxRef: eref})
			if err != nil {
				t.Fatal(err)
			}
			ss, err := snapshotfile.BuildLocalSource([]byte("{}"), []byte("{}"), cfg, memorycheckpoint.Descriptor{Version: 2, MemoryID: d.MemoryID})
			if err != nil {
				t.Fatal(err)
			}
			sref, _, err := sink.AbsorbSnapshot(ctx, ss)
			if err != nil {
				t.Fatal(err)
			}
			g.SnapshotRef = sref
			mr, err := memorycheckpoint.VersionedRecord(f.dir, gid, d, fd, sref, eref, "", "", nil, g.Capture)
			if err != nil {
				t.Fatal(err)
			}
			g.Memory = &mr
			if err = checkpoint.Commit(f.dir, g); err != nil {
				t.Fatal(err)
			}
			if err = g.EnsureMembers(f.dir); err != nil {
				t.Fatal(err)
			}
			records, _ := holder.NewStore(f.dir)
			finishDisk := func(d checkpoint.Disk) {
				t.Helper()
				v := checkpoint.DiskVersion{Version: 1, GroupID: gid, DiffID: d.Info.DiffID, CheckpointID: "C2", Generation: d.Generation}
				evidence, _ := json.Marshal(v)
				if err := records.Commit(d.ID, gid, holder.Completion{Ref: v.Ref(), Evidence: evidence}); err != nil {
					t.Fatal(err)
				}
			}
			finishMemory := func() {
				t.Helper()
				task, err := storage.HolderMemoryTask(f.dir, gid, d.MemoryID, "local", fd)
				if err != nil {
					t.Fatal(err)
				}
				source, _, err := task.Prepare(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer source.Close()
				completion, local, err := task.Save(ctx, source, task.Record)
				if err != nil {
					t.Fatal(err)
				}
				if local != nil {
					local.Close()
				}
				if err = records.Commit(d.MemoryID, gid, completion); err != nil {
					t.Fatal(err)
				}
			}
			for i, d := range g.Disks {
				if blocked != "disk" || i != len(g.Disks)-1 {
					finishDisk(d)
				}
			}
			if blocked != "memory" {
				finishMemory()
			} else {
				if err := records.Update(g.Memory.ID, gid, func(r *holder.Record) error { r.Error = "injected memory ENOSPC"; return nil }); err != nil {
					t.Fatal(err)
				}
				capture, err := ReadCheckpointCapture(ctx, f.dir, CurrentRun{SandboxID: "sid"}, "C2", gid)
				if err != nil || capture == nil || capture.FileReady || !strings.Contains(capture.SaveError, "injected memory ENOSPC") {
					t.Fatalf("memory save failure hidden: %+v %v", capture, err)
				}
			}
			source := Checkpoint{Directory: f.dir, SandboxID: "sid", SnapshotRef: sref, SandboxRef: eref, Retain: []CheckpointSource{}}
			plan, err := storage.checkpointKeepPlan(ctx, source)
			if err != nil {
				t.Fatal(err)
			}
			for _, d := range g.Disks {
				if !plan.diffVersions[d.Info.DiffID][f.cp.CheckpointID] {
					t.Fatalf("%s did not retain whole predecessor disk %s", blocked, d.Name)
				}
			}
			if !plan.files[filepath.Base(f.path)] {
				t.Fatal("predecessor E disappeared")
			}
			if plan.aliases["sid.sandbox"] != filepath.Base(epath) {
				t.Fatal("predecessor retargeted current alias")
			}
			for _, s := range f.stores {
				s.Close()
			}
			f.owner.Close()
			if err = storage.CleanupCheckpoint(ctx, source); !errors.Is(err, ErrCheckpointMemoryReadersBusy) {
				t.Fatalf("unfinished %s capture lost cleanup retry: %v", blocked, err)
			}
			if _, err := os.Stat(f.path); err != nil {
				t.Fatalf("predecessor carrier: %v", err)
			}
			if blocked == "memory" {
				finishMemory()
			} else {
				finishDisk(g.Disks[len(g.Disks)-1])
			}
			plan, err = storage.checkpointKeepPlan(ctx, source)
			if err != nil {
				t.Fatal(err)
			}
			for _, d := range g.Disks {
				if plan.diffVersions[d.Info.DiffID][f.cp.CheckpointID] {
					t.Fatal("completed successor kept predecessor")
				}
			}
			for _, s := range f.stores {
				s.Close()
			}
			f.owner.Close()
			if err = storage.CleanupCheckpoint(ctx, source); err != nil {
				t.Fatal(err)
			}
			for _, d := range g.Disks {
				view, err := diffstore.OpenExport(ctx, filepath.Join(f.dir, "diffs", d.Info.DiffID+".diff"), "C2", nil)
				if err != nil {
					t.Fatal(err)
				}
				view.Close()
				old, err := diffstore.OpenExport(ctx, filepath.Join(f.dir, "diffs", d.Info.DiffID+".diff"), f.cp.CheckpointID, nil)
				if err == nil {
					old.Close()
					t.Fatal("unreferenced predecessor version survived collection")
				}
			}
		})
	}
}
