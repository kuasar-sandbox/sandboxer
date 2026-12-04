package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

func TestCurrentDisksSDKUpdatesReusedDiffRunAndSurvivesClose(t *testing.T) {
	shape, launch, paths, _ := coldCheckpointHandoffFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	storage, err := artifact.NewProcessStorage(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	previous := artifact.CurrentRun{SandboxID: shape.SandboxID, InstanceID: "instance", RunID: "first"}
	shape.CurrentRun = &previous
	r, err := Start(ctx, SandboxSpec{Runtime: shape, Launch: launch})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	current := previous
	current.RunID = "second"
	shape.CurrentRun = &current
	r, err = Start(ctx, SandboxSpec{Runtime: shape, Launch: launch})
	if err != nil {
		t.Fatal(err)
	}
	for i, d := range r.disks {
		if r.spec.checkpointPlan.Disks[i].DiffID+".diff" != filepath.Base(paths[i]) {
			t.Fatalf("expected reused diff %s", paths[i])
		}
		if _, err := d.cow.WriteAt(bytes.Repeat([]byte{byte(40 + i)}, 512), 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Dir(filepath.Dir(paths[0]))
	if _, err := storage.ResetCurrentDisks(ctx, dir, previous, "stale"); err == nil {
		t.Fatal("accepted previous run")
	}
	if _, err := storage.ResetCurrentDisks(ctx, dir, current, "reset"); err != nil {
		t.Fatal(err)
	}
	for i, path := range paths {
		v, err := diffstore.OpenExport(ctx, path, "reset", nil)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]byte, 512)
		_, err = v.ReadAt(ctx, got, 0)
		v.Close()
		if err != nil || !bytes.Equal(got, bytes.Repeat([]byte{byte(40 + i)}, 512)) {
			t.Fatal("lost latest disk content", i, err)
		}
	}
}

func TestCurrentDisksRetainsLocalLowersAfterMaterializationRemoval(t *testing.T) {
	ctx := context.Background()
	temporary, output := t.TempDir(), t.TempDir()
	sink := snapshot.NewFileSink(temporary, "source", nil, false, nil)
	lower, _, err := sink.AbsorbOverlaySource(ctx, sparse.Dense(bytes.NewReader(bytes.Repeat([]byte{0x11}, 8192)), 8192))
	if err != nil {
		t.Fatal(err)
	}
	p := snapshotTestPortable(t)
	p.Boot.Root = config.PortableRootConfig{Base: "self", BaseFromRefs: []string{lower}}
	raw, err := config.MarshalPortableSandboxConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	src, err := sandboxfile.BuildSourceContext(ctx, sparse.Dense(bytes.NewReader(bytes.Repeat([]byte{0x22}, 8192)), 8192), nil, raw)
	if err != nil {
		t.Fatal(err)
	}
	parent, parentPath, err := sink.AbsorbSandbox(ctx, src)
	if err != nil {
		t.Fatal(err)
	}
	bases, err := p.Checkpointed(parent)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.SandboxConfig{Boot: config.BootConfig{Root: config.RootConfig{Base: parent, BaseFromRefs: []string{lower}}}}
	owner, err := diffstore.LockDirectory(output)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	plan, err := PrepareCheckpointDiskPlan(cfg, nil, output, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := plan.Bind(bases); err != nil {
		t.Fatal(err)
	}
	disk := plan.Disks[0]
	st, err := diffstore.Create(filepath.Join(output, "diffs", disk.DiffID+".diff"), diffstore.Options{DiffID: disk.DiffID, BaseID: disk.BaseID, LogicalSize: 8192})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	storage, err := artifact.NewProcessStorage(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	run := artifact.CurrentRun{SandboxID: "parent", InstanceID: "instance", RunID: "run"}
	err = RetainCurrentDiskPlan(ctx, storage, owner, &run, cfg, p, parent, plan, []int64{8192}, nil, RunOptions{SourceBinding: &RunSourceBinding{SandboxRef: parent, RuntimeRef: "file://" + parentPath, RelativeDir: temporary}})
	if err != nil {
		t.Fatal(err)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(temporary); err != nil {
		t.Fatal(err)
	}
	ref, err := storage.ResetCurrentDisks(ctx, output, run, "reset")
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := manifest.ParseRef(ref)
	if err != nil {
		t.Fatal(err)
	}
	f, err := storage.OpenFile(ctx, filepath.Join(output, parsed.Path), parsed)
	if err != nil {
		t.Fatal(err)
	}
	e, err := sandboxfile.Open(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	for i, ref := range append([]string{bases.Boot.Root.Base}, bases.Boot.Root.BaseFromRefs...) {
		parsed, _ := manifest.ParseRef(ref)
		f, err := storage.OpenFile(ctx, filepath.Join(output, parsed.Path), parsed)
		if err != nil {
			t.Fatal(err)
		}
		payload, _, err := sandboxfile.PayloadIfSandbox(ctx, f, false)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]byte, 8192)
		_, err = payload.ReadAt(ctx, got, 0)
		payload.Close()
		want := byte(0x22)
		if i > 0 {
			want = 0x11
		}
		if err != nil || !bytes.Equal(got, bytes.Repeat([]byte{want}, 8192)) {
			t.Fatal("retained lower content changed", err)
		}
	}
}

func TestOrdinarySlotUpdateKeepsSealedTopologyUntilCommit(t *testing.T) {
	ctx := t.Context()
	directory := t.TempDir()
	owner, err := diffstore.LockDirectory(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	storage, err := artifact.NewProcessStorage(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	slot := &config.DiskSlotConfig{}
	cfg := &config.SandboxConfig{Boot: config.BootConfig{Disks: []config.DiskConfig{{Name: "data", Slot: slot}}}}
	c0 := runFromDirectPortable(t)
	c0.Version = 2
	c0.Boot.Disks = []config.PortableDiskConfig{{Name: "data", Slot: slot}}
	c0.Mounts = []config.MountConfig{{Type: "disk", Source: "data", Target: "/data"}}
	bases, err := c0.Checkpointed("")
	if err != nil {
		t.Fatal(err)
	}
	plan, err := PrepareCheckpointDiskPlan(cfg, bases, directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	plan.Ordinary = true
	const size = 8192
	rootPath := plan.Disks[0].Path
	root, err := diffstore.OpenDisk(rootPath, nil, diffstore.DiffInit{CreateSize: size})
	if err != nil {
		t.Fatal(err)
	}
	if err := root.WaitMaterialized(ctx); err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	run := &artifact.CurrentRun{SandboxID: "unit", InstanceID: "node", RunID: "run"}
	if err := RetainCurrentDiskPlan(ctx, storage, owner, run, cfg, c0, "", plan, []int64{size, 0}, nil); err != nil {
		t.Fatal(err)
	}
	if err := storage.SealCurrentDisks(owner, *run); err != nil {
		t.Fatal(err)
	}
	rt := &Runtime{diskStorage: storage, checkpointOwner: owner, spec: RuntimeSpec{CurrentRun: run, checkpointPlan: plan}, diskSnapshot: &SnapshotHandler{Cfg: cfg, PortableConfig: c0, Disks: []SnapDiskRef{{Size: size}, {Slot: true}}}}
	bind, err := rt.planSlotBind(0, config.DiskV1{Kind: "disk", Version: 1}, "source", "bound", size, nil)
	if err != nil {
		t.Fatal(err)
	}
	disk, err := diffstore.OpenDisk(bind.DiffPath, nil, diffstore.DiffInit{CreateSize: size})
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	metadata := filepath.Join(directory, "current-disks.json")
	before, err := os.ReadFile(metadata)
	if err != nil {
		t.Fatal(err)
	}
	// The new writer is initialized, but an existing writer is no longer
	// available. Preparing the candidate must leave the sealed old set intact.
	if err := os.Rename(rootPath, rootPath+".held"); err != nil {
		t.Fatal(err)
	}
	if err := bind.Commit(ctx, disk); err == nil {
		t.Fatal("committed a changed writer")
	}
	after, err := os.ReadFile(metadata)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("failed bind replaced sealed topology: %s (%v)", after, err)
	}
	if err := os.Rename(rootPath+".held", rootPath); err != nil {
		t.Fatal(err)
	}
	if err := bind.Commit(ctx, disk); err != nil {
		t.Fatal(err)
	}
	var set artifact.CurrentDiskSet
	raw, err := os.ReadFile(metadata)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &set); err != nil {
		t.Fatal(err)
	}
	if len(set.Disks) != 2 || set.Disks[0].Identity == "" || set.Disks[1].Identity == "" || set.Disks[1].File != filepath.Join("diffs", filepath.Base(bind.DiffPath)) {
		t.Fatalf("unsealed bind result: %+v", set.Disks)
	}
}
