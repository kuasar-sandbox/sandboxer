package artifact

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

func TestEndedDiskUsesExactActiveStateWithoutCreatingVersion(t *testing.T) {
	f, s, run := retainedCurrentFixture(t)
	ctx := context.Background()
	before, e := os.ReadFile(filepath.Join(f.dir, "diffs", "data-1.diff"))
	requireDiskIO(t, e)
	refs, e := s.ListCheckpoints(ctx, f.dir)
	requireDiskIO(t, e)
	target := filepath.Join(t.TempDir(), "output")
	req := EndedCaptureRequest{Directory: f.dir, RunID: "wrong", DiskName: "data-a", Target: LocalCaptureTarget{Directory: target}}
	if _, e := s.ExportEnded(ctx, req); e == nil {
		t.Fatal("wrong run accepted")
	}
	if _, e := os.Stat(target); !os.IsNotExist(e) {
		t.Fatal("bad request created output")
	}
	req.RunID = run.RunID
	owner, e := diffstore.LockDirectory(f.dir)
	requireDiskIO(t, e)
	if _, e = s.ExportEnded(ctx, req); e == nil {
		t.Fatal("live directory exported")
	}
	requireDiskIO(t, owner.Close())
	result, e := s.ExportEnded(ctx, req)
	requireDiskIO(t, e)
	d, e := result.Disk.Disk.ResolveCaptured(target)
	requireDiskIO(t, e)
	got := readExportedDisk(t, s, d, target)
	if !bytes.Equal(got[:4096], bytes.Repeat([]byte{11}, 4096)) {
		t.Fatal("export selected a historical checkpoint")
	}
	after, e := os.ReadFile(filepath.Join(f.dir, "diffs", "data-1.diff"))
	requireDiskIO(t, e)
	if !bytes.Equal(before, after) {
		t.Fatal("ended export mutated source")
	}
	afterRefs, e := s.ListCheckpoints(ctx, f.dir)
	requireDiskIO(t, e)
	if len(refs) != len(afterRefs) {
		t.Fatal("ended export created a hidden version")
	}
	for _, raw := range append([]string{result.Disk.Disk.Base}, result.Disk.Disk.BaseFromRefs...) {
		ref, e := manifest.ParseRef(raw)
		requireDiskIO(t, e)
		if ref.Location == "" && filepath.Base(ref.Path) != ref.Path {
			t.Fatal("absolute output escaped", raw)
		}
	}
}
func TestEndedSandboxUsesLocalReceiverAndCaptureReport(t *testing.T) {
	ctx := context.Background()
	f, _, run := retainedCurrentFixture(t)
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, err)
	defer storage.Close()

	for _, mode := range []string{"local", "bundle"} {
		t.Run(mode, func(t *testing.T) {
			output := t.TempDir()
			result, err := storage.ExportEnded(ctx, EndedCaptureRequest{
				Directory: f.dir, RunID: run.RunID, Target: LocalCaptureTarget{Directory: output, Mode: mode},
			})
			requireDiskIO(t, err)
			requireDiskIO(t, result.Sandbox.ValidateCapture(RoleSandbox))
			if result.Sandbox.RemovedRefs == nil || result.Disk != nil {
				t.Fatalf("expected a roots-only Sandbox capture: %+v", result)
			}
			ref, err := manifest.ParseRef(result.Sandbox.SandboxRef)
			requireDiskIO(t, err)
			alias, err := os.Readlink(filepath.Join(output, run.SandboxID+".sandbox"))
			requireDiskIO(t, err)
			if alias != ref.Path {
				t.Fatalf("local alias %q does not name the captured root %q", alias, ref.Path)
			}
			reader := newPublisher(storage, nil, nil, nil)
			stream, scope, err := reader.open(ctx, result.Sandbox.SandboxRef, publishScope{relativeDir: output})
			requireDiskIO(t, err)
			root, err := sandboxfile.Open(ctx, stream)
			requireDiskIO(t, err)
			defer root.Close()
			disk, _, err := reader.open(ctx, root.Portable.Boot.Disks[0].Base, scope)
			requireDiskIO(t, err)
			payload, err := readPublishSource(ctx, disk)
			requireDiskIO(t, err)
			requireDiskIO(t, disk.Close())
			if !bytes.Equal(payload[:4096], bytes.Repeat([]byte{11}, 4096)) {
				t.Fatal("captured E lost the final disk state")
			}
			if mode == "bundle" {
				files, err := os.ReadDir(output)
				requireDiskIO(t, err)
				if ref.DigestScheme != "manifest" || len(files) != 2 {
					t.Fatalf("ordinary Bundle export should contain one Bundle and its alias, got %v", files)
				}
			}
		})
	}
}

func TestEndedOrdinaryWritersRequireInitializedIdentity(t *testing.T) {
	fixture := newDiffCheckpointFixture(t)
	ctx := context.Background()
	storage, e := NewProcessStorage(nil)
	requireDiskIO(t, e)
	defer storage.Close()
	dir := t.TempDir()
	owner, e := diffstore.LockDirectory(dir)
	requireDiskIO(t, e)
	run := CurrentRun{SandboxID: "fixture", InstanceID: "ordinary", RunID: "run-single"}
	var disks []CurrentDisk
	for i, id := range []string{"root", "a", "b"} {
		path := filepath.Join(dir, "diffs", id+".diff")
		d, e := diffstore.OpenDisk(path, nil, diffstore.DiffInit{CreateSize: 8192})
		requireDiskIO(t, e)
		_, e = d.WriteAt(bytes.Repeat([]byte{byte(21 + i)}, 4096), 0)
		requireDiskIO(t, e)
		requireDiskIO(t, d.Close())
		name := ""
		if i > 0 {
			name = fixture.cfg.Boot.Disks[i-1].Name
		}
		disks = append(disks, CurrentDisk{Name: name, File: filepath.Join("diffs", id+".diff"), Capacity: 8192, Format: "single"})
	}
	requireDiskIO(t, storage.RetainCurrentDisks(ctx, owner, run, fixture.cfg, disks, nil))
	requireDiskIO(t, owner.Close())
	req := EndedCaptureRequest{Directory: dir, RunID: run.RunID, DiskName: "data-b", Target: LocalCaptureTarget{Directory: t.TempDir()}}
	if _, e := storage.ExportEnded(ctx, req); e == nil {
		t.Fatal("unsealed writer accepted")
	}
	owner, e = diffstore.LockDirectory(dir)
	requireDiskIO(t, e)
	requireDiskIO(t, storage.SealCurrentDisks(owner, run))
	requireDiskIO(t, owner.Close())
	versions, e := storage.ListCheckpoints(ctx, dir)
	requireDiskIO(t, e)
	if len(versions) != 0 {
		t.Fatal("ordinary retention became checkpoint versions", versions)
	}

	result, e := storage.ExportEnded(ctx, req)
	requireDiskIO(t, e)
	d, e := result.Disk.Disk.ResolveCaptured(req.Target.Directory)
	requireDiskIO(t, e)
	if got := readExportedDisk(t, storage, d, req.Target.Directory); got[0] != 23 {
		t.Fatal("ordinary active state lost")
	}
	path := filepath.Join(dir, "diffs", "b.diff")
	requireDiskIO(t, os.Rename(path, path+".old"))
	replacement, e := diffstore.OpenDisk(path, nil, diffstore.DiffInit{CreateSize: 8192})
	requireDiskIO(t, e)
	requireDiskIO(t, replacement.Close())
	if _, e := storage.ExportEnded(ctx, req); e == nil {
		t.Fatal("replacement writer accepted")
	}
}
func TestSingleDiskCheckpointPublicationAndIndependentDeletion(t *testing.T) {
	f := newDiffCheckpointFixture(t)
	ctx := context.Background()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, e := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, e)
	defer storage.Close()
	path, e := WriteDiskCheckpoint(f.owner, nil, "fixture", f.cp.CheckpointID, "data-1", 8192, f.cfg.Boot.Disks[0], nil)
	requireDiskIO(t, e)
	output := t.TempDir()
	result, e := storage.PublishDisk(ctx, PublishDiskRequest{Source: FrozenPublishSource{Reference: path}, Target: PublicationTarget{Kind: PublicationDirectory, Directory: output}})
	requireDiskIO(t, e)
	report, e := result.Report()
	requireDiskIO(t, e)
	if len(report.RemovedRefs) != 0 {
		t.Fatal("checkpoint identity leaked in removedRefs")
	}
	for _, st := range f.stores {
		requireDiskIO(t, st.Close())
	}
	requireDiskIO(t, f.owner.Close())
	exact := []CheckpointRef{{ID: f.cp.CheckpointID, DiffID: "data-1"}}
	retained := Checkpoint{Directory: f.dir, SandboxID: "fixture", Retain: []CheckpointSource{{DiskCheckpoint: path}}}
	if e := storage.DeleteCheckpoints(ctx, retained, exact, nil); e == nil {
		t.Fatal("referenced single-disk checkpoint deleted")
	}
	retained.Retain = []CheckpointSource{}
	requireDiskIO(t, storage.DeleteCheckpoints(ctx, retained, exact, nil))
	disk, e := result.Disk.ResolveCaptured(output)
	requireDiskIO(t, e)
	if got := readExportedDisk(t, storage, disk, output, config.RefLocations{}); got[0] != 2 {
		t.Fatal("published disk depended on deleted checkpoint")
	}
}

// The small descriptor follows the same final-path protocol as its payload:
// concurrent writers may reuse it, but never replace an invalid existing file.
func TestCaptureDescriptorConcurrentReuseAndForeignPath(t *testing.T) {
	dir := t.TempDir()
	data := bytes.Repeat([]byte("descriptor"), 16384)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var writers sync.WaitGroup
	for range 8 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			if _, err := writeCaptureDescriptor(ctx, dir, "selected.disk.json", data); err != nil {
				t.Error(err)
			}
		}()
	}
	writers.Wait()
	path := filepath.Join(dir, "selected.disk.json")
	if err := os.WriteFile(path, []byte("foreign"), 0600); err != nil {
		t.Fatal(err)
	}
	short, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	if _, err := writeCaptureDescriptor(short, dir, "selected.disk.json", data); err == nil {
		t.Fatal("invalid existing descriptor accepted")
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "foreign" {
		t.Fatalf("overwrote foreign file: %q, %v", got, err)
	}
	link := filepath.Join(dir, "link.disk.json")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if _, err := writeCaptureDescriptor(ctx, dir, "link.disk.json", []byte("foreign")); err == nil {
		t.Fatal("symlink descriptor accepted")
	}
}
