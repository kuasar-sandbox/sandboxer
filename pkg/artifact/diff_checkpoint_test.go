package artifact

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

type diffCheckpointFixture struct {
	dir, path, ref string
	cfg            *config.PortableSandboxConfig
	cp             *sandboxfile.Checkpoint
	stores         []*diffstore.Store
	owner          *diffstore.DirectoryOwner
}

func newDiffCheckpointFixture(t *testing.T, parent ...string) *diffCheckpointFixture {
	return newDiffCheckpointFixtureWithKey(t, nil, parent...)
}

func newDiffCheckpointFixtureWithKey(t *testing.T, key *[32]byte, parent ...string) *diffCheckpointFixture {
	t.Helper()
	ctx := context.Background()
	f := &diffCheckpointFixture{dir: t.TempDir()}
	owner, err := diffstore.LockDirectory(f.dir)
	if err != nil {
		t.Fatal(err)
	}
	f.owner = owner
	t.Cleanup(func() { _ = owner.Close() })
	base := ""
	if len(parent) != 0 {
		base = parent[0]
	}
	_, p := publishPortable(t, base)
	p.Boot.Disks = []config.PortableDiskConfig{{Name: "data-a"}, {Name: "data-b"}}
	for _, disk := range p.Boot.Disks {
		p.Mounts = append(p.Mounts, config.MountConfig{Type: "disk", Source: disk.Name, Target: "/" + disk.Name})
	}
	f.cfg, err = p.Checkpointed("")
	if err != nil {
		t.Fatal(err)
	}
	f.cp = &sandboxfile.Checkpoint{Version: 1, CheckpointID: "cp-001", Root: sandboxfile.CheckpointDisk{DiffID: "root-1"}, Disks: []sandboxfile.CheckpointNamedDisk{{Name: "data-a", DiffID: "data-1"}, {Name: "data-b", DiffID: "data-2"}}}
	roots := []config.PortableRootConfig{f.cfg.Boot.Root, f.cfg.Boot.Disks[0].PortableRootConfig, f.cfg.Boot.Disks[1].PortableRootConfig}
	for i, id := range []string{"root-1", "data-1", "data-2"} {
		store, err := diffstore.Create(filepath.Join(f.dir, "diffs", id+".diff"), diffstore.Options{DiffID: id, BaseID: DiffCheckpointBaseID(roots[i]), LogicalSize: 8192, Key: key})
		if err != nil {
			t.Fatal(err)
		}
		f.stores = append(f.stores, store)
		t.Cleanup(func() { _ = store.Close() })
		if _, err := store.WriteAt(bytes.Repeat([]byte{byte(i + 1)}, 4096), 0); err != nil {
			t.Fatal(err)
		}
		if _, err := store.WriteAt(make([]byte, 4096), 4096); err != nil {
			t.Fatal(err)
		}
		if err := store.Checkpoint(ctx, f.cp.CheckpointID); err != nil {
			t.Fatal(err)
		}
	}
	source, err := sandboxfile.BuildCheckpointSource(ctx, f.cfg, f.cp)
	if err != nil {
		t.Fatal(err)
	}
	var codec tarstream.Codec
	if key != nil {
		codec, err = manifestcrypto.NewTarStreamCodec(*key)
		if err != nil {
			t.Fatal(err)
		}
	}
	sink := snapshot.NewFileSink(f.dir, "fixture", codec, key != nil, nil)
	f.ref, f.path, err = sink.AbsorbSandbox(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.CommitSandbox(ctx, f.ref, f.path); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestPublishCheckpointPreservesVersionsAndCleansExactSources(t *testing.T) {
	ctx := context.Background()
	f := newDiffCheckpointFixture(t)
	storage, _ := NewProcessStorage(plaintextRefConfig())
	defer storage.Close()
	before, err := os.ReadFile(f.path)
	if err != nil {
		t.Fatal(err)
	}
	for _, store := range f.stores {
		if _, err := store.WriteAt(bytes.Repeat([]byte{9}, 4096), 0); err != nil {
			t.Fatal(err)
		}
		if err := store.Checkpoint(ctx, "later"); err != nil {
			t.Fatal(err)
		}
	}
	out := t.TempDir()
	publisher, err := NewLocationPublisher(storage, "published", out, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	result, err := publisher.Publish(ctx, f.path)
	if err != nil {
		t.Fatal(err)
	}
	if err := publisher.Close(); err != nil {
		t.Fatal(err)
	}
	after, _ := os.ReadFile(f.path)
	if !bytes.Equal(before, after) {
		t.Fatal("source artifact changed")
	}
	ref, _ := manifest.ParseRef(result.Ref)
	stream, err := storage.OpenFileWithLocations(ctx, filepath.Join(out, ref.Path), ref, config.RefLocations{"published": out})
	if err != nil {
		t.Fatal(err)
	}
	root, err := sandboxfile.Open(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if root.Checkpoint != nil {
		t.Fatal("published checkpoint metadata survived")
	}
	buf := make([]byte, 8192)
	if _, err := root.Payload.ReadAt(ctx, buf, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf[:4096], bytes.Repeat([]byte{1}, 4096)) || !bytes.Equal(buf[4096:], make([]byte, 4096)) {
		t.Fatal("published root changed after active overwrite")
	}
	for i, disk := range root.Portable.Boot.Disks {
		r, _ := manifest.ParseRef(disk.Base)
		s, err := storage.OpenFileWithLocations(ctx, filepath.Join(out, r.Path), r, config.RefLocations{"published": out})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.ReadAt(ctx, buf, 0); err != nil {
			t.Fatal(err)
		}
		_ = s.Close()
		if !bytes.Equal(buf[:4096], bytes.Repeat([]byte{byte(i + 2)}, 4096)) {
			t.Fatal("published data disk mismatch")
		}
	}
	for _, store := range f.stores {
		ids, err := store.ListCheckpoints(ctx)
		if err != nil || len(ids) != 2 {
			t.Fatalf("default publication deleted versions: %v %v", ids, err)
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.owner.Close(); err != nil {
		t.Fatal(err)
	}
	if err := storage.DeleteCheckpoints(ctx, Checkpoint{Directory: f.dir, SandboxID: "fixture", Retain: []CheckpointSource{}}, []CheckpointRef{{ID: f.cp.CheckpointID, DiffID: f.cp.Root.DiffID}, {ID: f.cp.CheckpointID, DiffID: f.cp.Disks[0].DiffID}, {ID: f.cp.CheckpointID, DiffID: f.cp.Disks[1].DiffID}}, nil); err != nil {
		t.Fatal(err)
	}
	if err := storage.DeleteCheckpoints(ctx, Checkpoint{Directory: f.dir, SandboxID: "fixture", Retain: []CheckpointSource{}}, []CheckpointRef{{ID: f.cp.CheckpointID, DiffID: f.cp.Root.DiffID}, {ID: f.cp.CheckpointID, DiffID: f.cp.Disks[0].DiffID}, {ID: f.cp.CheckpointID, DiffID: f.cp.Disks[1].DiffID}}, nil); err != nil {
		t.Fatalf("retry: %v", err)
	}
	refs, err := storage.ListDiffCheckpoints(ctx, f.dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 3 {
		t.Fatalf("later versions lost: %v", refs)
	}
	for _, r := range refs {
		if r.ID != "later" {
			t.Fatal("wrong version deleted")
		}
	}
}

func TestPinnedCheckpointReopenAndMaterializeAfterDelete(t *testing.T) {
	ctx := context.Background()
	f := newDiffCheckpointFixture(t)
	storage, _ := NewProcessStorage(nil)
	defer storage.Close()
	pins, err := storage.PinDiffCheckpoints(ctx, f.dir, f.cp)
	if err != nil {
		t.Fatal(err)
	}
	defer pins.Close()
	ids, err := pins.ReopenIDs(f.dir, f.cfg)
	if err != nil || len(ids) != 3 {
		t.Fatalf("unchanged reopen: %v %v", ids, err)
	}
	if _, err := f.stores[0].WriteAt(bytes.Repeat([]byte{8}, 4096), 0); err != nil {
		t.Fatal(err)
	}
	ids, err = pins.ReopenIDs(f.dir, f.cfg)
	if err != nil || ids != nil {
		t.Fatalf("changed active reopened: %v %v", ids, err)
	}
	for _, store := range f.stores {
		if err := store.DeleteCheckpoint(ctx, f.cp.CheckpointID); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := storage.PinDiffCheckpoints(ctx, f.dir, f.cp); !errors.Is(err, diffstore.ErrNotExist) {
		t.Fatalf("deleted version still visible: %v", err)
	}
	out := t.TempDir()
	result, err := storage.MaterializePinnedCheckpoint(ctx, f.path, nil, out, pins)
	if err != nil {
		t.Fatal(err)
	}
	ref, _ := manifest.ParseRef(result.Ref)
	stream, err := storage.OpenFileWithLocations(ctx, filepath.Join(out, ref.Path), ref, nil)
	if err != nil {
		t.Fatal(err)
	}
	root, err := sandboxfile.Open(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	buf := make([]byte, 4096)
	if _, err := root.Payload.ReadAt(ctx, buf, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf, bytes.Repeat([]byte{1}, 4096)) {
		t.Fatal("pinned deleted source was changed")
	}
}

func TestCheckpointRewriteReduceMaterializes(t *testing.T) {
	ctx := context.Background()
	f := newDiffCheckpointFixture(t)
	storage, _ := NewProcessStorage(plaintextRefConfig())
	defer storage.Close()
	out := t.TempDir()
	p, err := NewLocationPublisher(storage, "published", out, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	result, err := p.PublishWithOptions(ctx, f.path, RewriteOptions{ReduceAny: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	ref, _ := manifest.ParseRef(result.Ref)
	stream, err := storage.OpenFileWithLocations(ctx, filepath.Join(out, ref.Path), ref, config.RefLocations{"published": out})
	if err != nil {
		t.Fatal(err)
	}
	root, err := sandboxfile.Open(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if root.Checkpoint != nil || root.Portable.IsCheckpoint() {
		t.Fatal("rewrite retained local checkpoint")
	}
}

func TestCheckpointReplacementUsesOriginalImmutableSelector(t *testing.T) {
	ctx := context.Background()
	lowerDir := t.TempDir()
	sink := snapshot.NewFileSink(lowerDir, "base", nil, false, nil)
	lower, path, err := sink.AbsorbOverlaySource(ctx, publishSource(t, bytes.Repeat([]byte{0x33}, 8192)))
	if err != nil {
		t.Fatal(err)
	}
	f := newDiffCheckpointFixture(t, lower)
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.dir, filepath.Base(path)), body, 0600); err != nil {
		t.Fatal(err)
	}
	replacement, _ := manifest.ParseRef(lower)
	replacement.Location = "shared"
	storage, _ := NewProcessStorage(plaintextRefConfig())
	defer storage.Close()
	out := t.TempDir()
	p, err := NewLocationPublisher(storage, "published", out, config.RefLocations{"shared": lowerDir}, nil)
	if err != nil {
		t.Fatal(err)
	}
	result, err := p.PublishWithOptions(ctx, f.path, RewriteOptions{Replacements: []RefReplacement{{Old: lower, New: replacement.String()}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	ref, _ := manifest.ParseRef(result.Ref)
	stream, err := storage.OpenFileWithLocations(ctx, filepath.Join(out, ref.Path), ref, config.RefLocations{"published": out})
	if err != nil {
		t.Fatal(err)
	}
	root, err := sandboxfile.Open(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if root.Checkpoint != nil || len(root.Portable.Boot.Root.BaseFromRefs) != 1 || root.Portable.Boot.Root.BaseFromRefs[0] != replacement.String() {
		t.Fatalf("wrong replaced materialized graph: %+v", root.Portable.Boot.Root)
	}
	for _, raw := range result.RemovedRefs {
		if strings.Contains(raw, "checkpoint-temp-") {
			t.Fatalf("temporary source leaked into result: %s", raw)
		}
	}
}

func TestCleanupRetiredDiffStillValidatesFilenameIdentity(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "diffs"), 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "diffs", "wrong.diff")
	store, err := diffstore.Create(path, diffstore.Options{DiffID: "actual", LogicalSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Checkpoint(ctx, "cp"); err != nil {
		t.Fatal(err)
	}
	view, err := store.Export(ctx, "cp")
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	if err := store.Retire(ctx); !errors.Is(err, diffstore.ErrBusy) {
		t.Fatalf("retire while pinned: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	err = cleanupDiffVersionSet(ctx, dir, nil)
	if err == nil || !strings.Contains(err.Error(), "identity differs") {
		t.Fatalf("wrong retired identity accepted: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("mismatched DIFF removed: %v", err)
	}
}

func TestCheckpointPinsEnforceExplicitLocalRequired(t *testing.T) {
	f := newDiffCheckpointFixture(t)
	key := [32]byte{0x54}
	codec, err := manifestcrypto.NewTarStreamCodec(key)
	if err != nil {
		t.Fatal(err)
	}
	storage, err := NewProcessStorageWithLocalAccess(nil, func() ([32]byte, error) { return key, nil }, codec, true)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	if _, err := storage.PinDiffCheckpoints(context.Background(), f.dir, f.cp); !errors.Is(err, diffstore.ErrPlaintextForbidden) {
		t.Fatalf("plaintext checkpoint accepted by required policy: %v", err)
	}
}

// The cancellation check is a deterministic execution boundary after directory
// ownership but before the exact version mutation; it does not cancel the call.
type checkpointDirectorySwapContext struct {
	context.Context
	once sync.Once
	swap func()
}

func (c *checkpointDirectorySwapContext) Err() error {
	c.once.Do(c.swap)
	return c.Context.Err()
}

func TestMaterializeCheckpointOnMaximumDepthPureDisk(t *testing.T) {
	ctx := context.Background()
	f := newDiffCheckpointFixture(t)
	storage, err := NewProcessStorage(nil)
	requireDiskIO(t, err)
	defer storage.Close()
	sink := snapshot.NewFileSink(f.dir, "depth", nil, false, nil)
	defer sink.Close()
	// Each newly written top overrides block 0 and inherits block 1 from
	// the oldest immutable layer. All parents have distinct identities.
	refs := make([]string, config.MaxPortableLayerRefs+1)
	for i := range refs {
		data := make([]byte, 8192)
		data[0] = byte(i + 1)
		var holes []sparse.Extent
		if i == len(refs)-1 {
			data[4096] = 'B'
		} else {
			holes = []sparse.Extent{{Offset: 4096, Size: 4096}}
		}
		refs[i], _, err = sink.AbsorbOverlay(ctx, bytes.NewReader(data), holes)
		requireDiskIO(t, err)
	}
	d := &f.cfg.Boot.Disks[0]
	d.Base, d.BaseFromRefs, d.PureBlock = refs[0], refs[1:], true
	f.cfg.Version = 2
	err = f.cfg.Validate()
	requireDiskIO(t, err)
	const id = "deep-writer"
	writer, err := diffstore.Create(filepath.Join(f.dir, "diffs", id+".diff"), diffstore.Options{DiffID: id, BaseID: DiffCheckpointBaseID(d.PortableRootConfig), LogicalSize: 8192})
	requireDiskIO(t, err)
	_, err = writer.WriteAt(bytes.Repeat([]byte{'T'}, 4096), 0)
	requireDiskIO(t, err)
	requireDiskIO(t, writer.Checkpoint(ctx, f.cp.CheckpointID))
	requireDiskIO(t, writer.Close())
	f.cp.Disks[0].DiffID = id
	f.cp.Generation = sandboxfile.NewFrozenGeneration()
	saved, err := sandboxfile.BuildCheckpointSource(ctx, f.cfg, f.cp)
	requireDiskIO(t, err)
	raw, path, err := sink.AbsorbSandbox(ctx, saved)
	requireDiskIO(t, err)
	ref, err := manifest.ParseRef(raw)
	requireDiskIO(t, err)
	file, err := storage.OpenFile(ctx, path, ref)
	requireDiskIO(t, err)
	root, err := sandboxfile.Open(ctx, file)
	requireDiskIO(t, err)
	defer root.Close()
	p := newPublisher(storage, nil, nil, nil)
	scope := publishScope{relativeDir: f.dir}
	result, clean, err := p.materializeCheckpointRoot(ctx, scope, root)
	requireDiskIO(t, err)
	defer clean()
	defer result.Close()
	out := result.Portable.Boot.Disks[0]
	if out.Base == "" || len(out.BaseFromRefs) != 0 || !out.PureBlock {
		t.Fatalf("materialized graph: %+v", out)
	}
	view, _, err := p.open(ctx, out.Base, scope)
	requireDiskIO(t, err)
	defer view.Close()
	buf := make([]byte, 8192)
	_, err = view.ReadAt(ctx, buf, 0)
	requireDiskIO(t, err)
	if buf[0] != 'T' || buf[4096] != 'B' {
		t.Fatal("lost written or inherited blocks")
	}
	livePublisher := liveTestPublisher(t)
	whole, err := livePublisher.PlanCheckpointLive(ctx, FrozenPublishSource{Reference: path}, "owner", f.cp.CheckpointID)
	requireDiskIO(t, err)
	frozen, err := whole.Checkpoint()
	requireDiskIO(t, err)
	requireDiskIO(t, whole.Close())
	projected, _, err := frozen.SelectDisk(d.Name)
	requireDiskIO(t, err)
	single, err := livePublisher.PlanCheckpointLive(ctx, FrozenPublishSource{Reference: path, DiskName: d.Name}, "owner", f.cp.CheckpointID)
	requireDiskIO(t, err)
	if projected.Base != single.Disk.Base || len(single.References()) != 1 {
		t.Fatalf("unexpected compacted Live projection: %s != %s", projected.Base, single.Disk.Base)
	}
	_, err = single.owner.objects[projected.Base].source.ReadAt(ctx, buf, 0)
	requireDiskIO(t, err)
	if buf[0] != 'T' || buf[4096] != 'B' {
		t.Fatal("incomplete compacted Live disk")
	}
	requireDiskIO(t, single.Close())
	// Single-disk export also has to compact this complete graph, even when
	// ordinary publication would retain its already-located immutable layers.
	for i, raw := range refs {
		ref, err := manifest.ParseRef(raw)
		requireDiskIO(t, err)
		ref.Location = "parents"
		refs[i] = ref.String()
	}
	d.Base, d.BaseFromRefs = refs[0], refs[1:]
	saved, err = sandboxfile.BuildCheckpointSource(ctx, f.cfg, f.cp)
	requireDiskIO(t, err)
	_, path, err = sink.AbsorbSandbox(ctx, saved)
	requireDiskIO(t, err)
	mc, key := sourceBundleConfig(manifestcrypto.LocalOff)
	exporter, err := NewProcessStorageWithCustomerKey(mc, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, err)
	defer exporter.Close()
	outputDir := t.TempDir()
	disk, err := exporter.publishTestDisk(ctx, diskPublishInput{SourceRef: path, DiskName: d.Name, RefLocations: config.RefLocations{"parents": f.dir}, Target: PublicationTarget{Kind: PublicationDirectory, Directory: outputDir}})
	requireDiskIO(t, err)
	if len(disk.BaseFromRefs) != 0 {
		t.Fatalf("maximum-depth export was not compacted: %+v", disk)
	}
	data := readExportedDisk(t, exporter, disk, outputDir)
	if data[0] != 'T' || data[4096] != 'B' {
		t.Fatal("disk export lost written or inherited blocks during compaction")
	}
}
