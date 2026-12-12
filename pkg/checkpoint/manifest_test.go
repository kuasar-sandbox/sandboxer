package checkpoint

import (
	"errors"
	"os"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

func TestSuccessorIdentityPhasesAndOfflineFailure(t *testing.T) {
	dir := t.TempDir()
	id, _ := resource.NewClientID()
	process, _ := resource.IdentifyProcess(os.Getpid())
	g := Manifest{Version: 1, ID: id, CheckpointID: "C1", Generation: sandboxfile.NewFrozenGeneration(), SandboxRef: "E", DirectoryIdentity: "directory", Producer: process, Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: "sid"}}, Disks: []Disk{{ID: DiskID(id, "root"), Name: "root", Role: "overlay", Generation: 1, Info: diffstore.Info{DiffID: "root", BaseID: "base", LogicalSize: 4096}, Data: FileIdentity{Inode: 1}}}}
	if err := Commit(dir, g); err != nil {
		t.Fatal(err)
	}
	first, err := ClaimSuccessor(dir, id, "R2")
	if err != nil {
		t.Fatal(err)
	}
	again, err := ClaimSuccessor(dir, id, "R2")
	if err != nil || !first.sameClaim(again) || first.Phase != again.Phase {
		t.Fatal("claim replay", err)
	}
	if _, err = ClaimSuccessor(dir, id, "other"); !errors.Is(err, diffstore.ErrBusy) {
		t.Fatal("competing successor accepted", err)
	}
	if err = CheckRunOwnership(dir, "R2"); !errors.Is(err, holder.ErrUnavailable) {
		t.Fatal("pending cache treated as disk", err)
	}
	if err = SetSuccessorPhase(dir, id, first, "failed"); err != nil {
		t.Fatal(err)
	}
	if err = ReleaseSuccessor(dir, id, first); err != nil {
		t.Fatal(err)
	}
	if err = CheckRunOwnership(dir, "R2"); !errors.Is(err, holder.ErrUnavailable) {
		t.Fatal("failed run lost failure fence", err)
	}
	next, err := ClaimSuccessor(dir, id, "R3")
	if err != nil {
		t.Fatal(err)
	}
	if err = CheckSuccessor(dir, id, first); !errors.Is(err, holder.ErrStale) {
		t.Fatal("late notification accepted", err)
	}
	if err = CheckRunOwnership(dir, "R2"); !errors.Is(err, holder.ErrUnavailable) {
		t.Fatal("new claim erased failed run", err)
	}
	if err = SetSuccessorPhase(dir, id, next, "owned"); err != nil {
		t.Fatal(err)
	}
	if err = CheckRunOwnership(dir, "R3"); err != nil {
		t.Fatal(err)
	}
	if err = ReleaseSuccessor(dir, id, next); err != nil {
		t.Fatal(err)
	}
}
