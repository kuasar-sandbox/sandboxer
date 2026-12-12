package artifact

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

func TestOpenCheckpointMemberRepairsOnlyUnownedExactCompletion(t *testing.T) {
	for _, stale := range []bool{false, true} {
		name := "exact"
		if stale {
			name = "stale"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			f := newDiffCheckpointFixture(t)
			s, err := NewProcessStorageWithLocalAccess(nil, nil, nil, false)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			id, _ := resource.NewClientID()
			process, _ := resource.IdentifyProcess(os.Getpid())
			info := f.stores[0].Info()
			v, err := f.stores[0].Export(ctx, f.cp.CheckpointID)
			if err != nil {
				t.Fatal(err)
			}
			generation := v.FrozenGeneration()
			v.Close()
			if stale {
				generation++
			}
			d := checkpoint.Disk{ID: checkpoint.DiskID(id, info.DiffID), Name: "root", Role: "overlay", Generation: generation, Info: info, Data: checkpoint.FileIdentity{Inode: 1}}
			g := checkpoint.Manifest{Version: 1, ID: id, CheckpointID: f.cp.CheckpointID, Generation: sandboxfile.NewFrozenGeneration(), SandboxRef: f.ref, DirectoryIdentity: f.owner.Identity, Producer: process,
				Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: "sid"}}, Disks: []checkpoint.Disk{d}}
			if err = checkpoint.Commit(f.dir, g); err != nil {
				t.Fatal(err)
			}
			if err = g.EnsureMembers(f.dir); err != nil {
				t.Fatal(err)
			}
			records, _ := holder.NewStore(f.dir)
			r, _ := records.Read(d.ID)
			if err := records.Update(id, id, func(r *holder.Record) error { r.ExecutionRetired = true; return nil }); err != nil {
				t.Fatal(err)
			}
			claim, err := records.Claim([]holder.Record{r}, false)
			if err != nil {
				t.Fatal(err)
			}
			if v, err := s.OpenCheckpointMember(ctx, f.dir, id, info.DiffID); err == nil {
				v.Close()
				t.Fatal("live owner bypassed")
			}
			current, _ := records.Read(d.ID)
			if current.Complete {
				t.Fatal("live completion repaired")
			}
			capture, readErr := ReadCheckpointCapture(ctx, f.dir, CurrentRun{SandboxID: "sid"}, g.CheckpointID, id)
			if readErr != nil || capture == nil || capture.FileReady || capture.Lost() {
				t.Fatalf("live writer classified as lost: %+v %v", capture, readErr)
			}
			claim.Close()
			capture, readErr = ReadCheckpointCapture(ctx, f.dir, CurrentRun{SandboxID: "sid"}, g.CheckpointID, id)
			if stale {
				if !errors.Is(readErr, holder.ErrConflict) {
					t.Fatalf("stale capture accepted: %+v %v", capture, readErr)
				}
			} else if readErr != nil || capture == nil || !capture.FileReady || capture.Lost() {
				t.Fatalf("recovery before consumer open: %+v %v", capture, readErr)
			}
			for range 2 {
				v, err := s.OpenCheckpointMember(ctx, f.dir, id, info.DiffID)
				if stale {
					if !errors.Is(err, holder.ErrConflict) {
						t.Fatalf("stale generation accepted: %v", err)
					}
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				if v.FrozenGeneration() != generation {
					t.Fatal("wrong recovered generation")
				}
				v.Close()
				current, _ = records.Read(d.ID)
				if !current.Complete {
					t.Fatal("normal open did not repair")
				}
			}
		})
	}
}
