package artifact

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

func TestCommittedCaptureBeforeMemberCreation(t *testing.T) {
	dir := t.TempDir()
	id, _ := resource.NewClientID()
	process, _ := resource.IdentifyProcess(os.Getpid())
	run := CurrentRun{SandboxID: "sid", InstanceID: "instance", RunID: "R1"}
	g := checkpoint.Manifest{Version: 1, ID: id, CheckpointID: "C1", Generation: sandboxfile.NewFrozenGeneration(), SandboxRef: "E",
		DirectoryIdentity: "directory", Producer: process, Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: run.SandboxID, InstanceID: run.InstanceID, RunID: run.RunID}, OperationID: "operation"},
		Disks: []checkpoint.Disk{{ID: checkpoint.DiskID(id, "root"), Name: "root", Role: "overlay", Generation: 1, Info: diffstore.Info{DiffID: "root", BaseID: "base", LogicalSize: 4096}, Data: checkpoint.FileIdentity{Inode: 1}}}}
	if c, err := ReadCheckpointCapture(context.Background(), dir, run, "C1"); err != nil || c != nil {
		t.Fatalf("verified absence: %+v %v", c, err)
	}
	if err := checkpoint.Commit(dir, g); err != nil {
		t.Fatal(err)
	}
	for _, attempt := range [][]string{nil, {id}} {
		c, err := ReadCheckpointCapture(context.Background(), dir, run, "C1", attempt...)
		if err != nil || c == nil || !c.Committed || c.GroupID != id || c.FileReady || c.SourceUnavailable || c.HostOperationID != "operation" {
			t.Fatalf("committed pending capture: %+v %v", c, err)
		}
	}
	if err := g.EnsureMembers(dir); err != nil {
		t.Fatal(err)
	}
	records, _ := holder.NewStore(dir)
	if err := records.MarkDeleting(g.Disks[0].ID, false); err != nil {
		t.Fatal(err)
	}
	if c, err := ReadCheckpointCapture(context.Background(), dir, run, "C1"); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("damaged committed member became absence: %+v %v", c, err)
	}
}
