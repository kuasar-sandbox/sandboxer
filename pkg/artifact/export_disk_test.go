package artifact

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

func requireDiskIO(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func readExportedDisk(t *testing.T, st *ProcessStorage, d DiskV1, directory string, locations ...config.RefLocations) []byte {
	t.Helper()
	ctx := context.Background()
	var err error
	d, err = d.ResolveCaptured(directory)
	requireDiskIO(t, err)
	var loc config.RefLocations
	if len(locations) > 0 {
		loc = locations[0]
	}
	var streams []fetch.Stream
	for _, raw := range append([]string{d.Base}, d.BaseFromRefs...) {

		stream, _, err := newPublisher(st, loc, nil, nil).open(ctx, raw, publishScope{})
		requireDiskIO(t, err)
		streams = append(streams, stream)
	}
	view := fetch.NewLayered(streams...)
	defer view.Close()
	b := make([]byte, *d.Size)
	n, err := view.ReadAt(ctx, b, 0)
	if n != len(b) || err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("read: %d, %v", n, err)
	}
	return b
}

func TestExportDiskIndependentCarriersEAndS(t *testing.T) {
	mc, key := sourceBundleConfig(manifestcrypto.LocalOff)
	st, err := NewProcessStorageWithCustomerKey(mc, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, err)
	defer st.Close()
	compareExportedDisks(t, st, false)
}

func TestExportDiskStoreEAndS(t *testing.T) {
	_, st := manifestPublisherFixture(t)
	compareExportedDisks(t, st, true)
}

func borrowedDiskBundle(t *testing.T, storage *ProcessStorage) (*ProcessStorage, string, string) {
	t.Helper()
	ctx := context.Background()
	cfg := storage.ManifestConfig()
	sourceDir := t.TempDir()
	sink, err := snapshot.NewBundleSink(ctx, sourceDir, "source", cfg, storage.CustomerKeyFunc(), nil)
	requireDiskIO(t, err)
	defer sink.Close()
	const page = 4096
	parent := bytes.Repeat([]byte{'P'}, 2*page)
	parentRef, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(parent), nil)
	requireDiskIO(t, err)
	top := bytes.Repeat([]byte{'T'}, 2*page)
	topRef, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(top), []sparse.Extent{{Offset: 0, Size: page}})
	requireDiskIO(t, err)
	_, portable := publishPortable(t, "")
	portable.Version = 2
	portable.Boot.Disks = []config.PortableDiskConfig{{
		Name: "work", PureBlock: true, PortableRootConfig: config.PortableRootConfig{Base: topRef, BaseFromRefs: []string{parentRef}},
	}}
	portable.Mounts = append(portable.Mounts, config.MountConfig{Type: "disk", Source: "work", Target: "/work"})
	body, err := config.MarshalPortableSandboxConfig(portable)
	requireDiskIO(t, err)
	source, err := sandboxfile.BuildSource(publishSource(t, make([]byte, page)), nil, body)
	requireDiskIO(t, err)
	rootRef, _, err := sink.AbsorbSandbox(ctx, source)
	requireDiskIO(t, err)
	requireDiskIO(t, sink.CommitSandbox(ctx, rootRef, ""))
	requireDiskIO(t, sink.Close())

	rootKey, err := manifest.ParseKeyRef(rootRef)
	requireDiskIO(t, err)
	path := filepath.Join(sourceDir, manifest.HexKey(rootKey)+".bundle")
	bundle, err := storage.OpenFile(ctx, path, manifest.Ref{Scheme: manifest.RefSchemeFile, Path: path})
	requireDiskIO(t, err)
	t.Cleanup(func() { requireDiskIO(t, bundle.Close()) })
	reader := storage.BorrowWithFetcher(bundle.ScopedFetcher())
	t.Cleanup(func() { requireDiskIO(t, reader.Close()) })
	return reader, rootRef, sourceDir
}

func TestExportDiskBorrowedLayersRequireUpload(t *testing.T) {
	ctx := context.Background()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, err)
	defer storage.Close()
	reader, rootRef, _ := borrowedDiskBundle(t, storage)
	publisher := newPublisher(reader, nil, nil, nil)
	err = publisher.withDiskTable(ctx, diskPublishInput{SourceRef: rootRef}, func(cfg *config.PortableSandboxConfig, cp *sandboxfile.Checkpoint, scope publishScope) error {
		layers, err := publisher.openSavedDisk(ctx, cfg, cp, scope, "work")
		requireDiskIO(t, err)
		defer closeDiskLayers(layers)
		if len(layers) != 2 || layers[0].portable != "" || layers[1].portable != "" {
			t.Fatal("source Bundle layer was marked present in destination Store")
		}
		return nil
	})
	requireDiskIO(t, err)
}

func TestExportDiskUploadsLayersFromBorrowedBundle(t *testing.T) {
	_, storage := manifestPublisherFixture(t)
	reader, rootRef, sourceDir := borrowedDiskBundle(t, storage)
	disk, err := reader.publishTestDisk(context.Background(), diskPublishInput{SourceRef: rootRef, DiskName: "work", Target: PublicationTarget{Kind: PublicationStore}})
	requireDiskIO(t, err)
	requireDiskIO(t, os.RemoveAll(sourceDir))
	const page = 4096
	got := readExportedDisk(t, storage, disk, "")
	if !bytes.Equal(got[:page], bytes.Repeat([]byte{'P'}, page)) || !bytes.Equal(got[page:], bytes.Repeat([]byte{'T'}, page)) {
		t.Fatal("exported disk lost its inherited or written page")
	}
}

func TestExportDiskUploadsLayersToNamedLocation(t *testing.T) {
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, err)
	defer storage.Close()
	reader, rootRef, sourceDir := borrowedDiskBundle(t, storage)
	targetDir := filepath.Join(t.TempDir(), "published")
	locations := config.RefLocations{"input": sourceDir}
	disk, err := reader.publishTestDisk(context.Background(), diskPublishInput{SourceRef: rootRef, DiskName: "work", RefLocations: locations, Target: PublicationTarget{Kind: PublicationDirectory, Directory: targetDir, Location: "workspace"}})
	requireDiskIO(t, err)
	if !maps.Equal(locations, config.RefLocations{"input": sourceDir}) {
		t.Fatalf("export mutated input mappings: %v", locations)
	}
	var bundlePath string
	for _, raw := range append([]string{disk.Base}, disk.BaseFromRefs...) {
		ref, err := manifest.ParseRef(raw)
		requireDiskIO(t, err)
		if ref.Scheme != manifest.RefSchemeFile || ref.Location != "workspace" || ref.DigestScheme != "manifest" || filepath.Ext(ref.Path) != ".bundle" || filepath.Base(ref.Path) != ref.Path {
			t.Fatalf("named publication returned nonportable ref %q", raw)
		}
		if bundlePath != "" && ref.Path != bundlePath {
			t.Fatalf("selected layers were split across Bundles: %s != %s", ref.Path, bundlePath)
		}
		bundlePath = ref.Path
	}
	files, err := os.ReadDir(targetDir)
	requireDiskIO(t, err)
	if len(files) != 1 || files[0].Name() != bundlePath {
		t.Fatalf("named publication must commit exactly one Bundle, got %v", files)
	}
	requireDiskIO(t, os.RemoveAll(sourceDir))
	got := readExportedDisk(t, storage, disk, targetDir, config.RefLocations{"workspace": targetDir})
	const page = 4096
	if !bytes.Equal(got[:page], bytes.Repeat([]byte{'P'}, page)) || !bytes.Equal(got[page:], bytes.Repeat([]byte{'T'}, page)) {
		t.Fatal("named export lost inherited or written data")
	}
}

// A disk exporter must accept sequential checkpoint sources without an
// identity prepass that consumes the payload before the destination write.
type singlePassDiskStream struct {
	sparse.Source
	next   uint64
	closed bool
}

func (s *singlePassDiskStream) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if off < s.next {
		return 0, errors.New("disk source payload was read twice")
	}
	n, err := s.Source.ReadAt(ctx, b, off)
	s.next = off + uint64(n)
	return n, err
}

func (s *singlePassDiskStream) RunAt(off, limit uint64) (sparse.Run, error) {
	run, err := s.Source.RunAt(off, limit)
	if err != nil {
		return nil, err
	}
	return singlePassDiskRun{Run: run, source: s}, nil
}

func (s *singlePassDiskStream) Close() error { s.closed = true; return nil }

type singlePassDiskRun struct {
	sparse.Run
	source *singlePassDiskStream
}

func (r singlePassDiskRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	return r.source.ReadAt(ctx, b, r.Offset()+off)
}

func TestDiskDirectoryRejectsNonRepeatableSource(t *testing.T) {
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, err)
	defer storage.Close()
	stream := &singlePassDiskStream{Source: publishSource(t, bytes.Repeat([]byte{0x73}, 3*4096))}
	target := t.TempDir()
	_, err = storage.publishSavedDisk(context.Background(), diskPublishInput{Target: PublicationTarget{Kind: PublicationDirectory, Directory: target, Location: "out"}}, []savedDiskLayer{{Stream: stream, size: stream.Size()}})
	if err == nil || !stream.closed {
		t.Fatalf("unstable source accepted or left open: %v", err)
	}
	files, e := os.ReadDir(target)
	requireDiskIO(t, e)
	if len(files) != 0 {
		t.Fatalf("failed writer left files: %v", files)
	}
}

func compareExportedDisks(t *testing.T, st *ProcessStorage, upload bool) {
	t.Helper()
	ctx := context.Background()
	var err error
	src, dest := t.TempDir(), t.TempDir()
	sink := snapshot.NewFileSink(src, "source", nil, false, nil)
	defer sink.Close()
	const page = 4096
	refs := make([]string, 2)
	for i, v := range []byte{'A', 'B'} {
		refs[i], _, err = sink.AbsorbOverlay(ctx, bytes.NewReader(bytes.Repeat([]byte{v}, 3*page)), nil)
		requireDiskIO(t, err)
	}
	data := make([]byte, 3*page)
	copy(data[page:], bytes.Repeat([]byte{'T'}, page))
	top, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(data), []sparse.Extent{{Offset: 0, Size: page}})
	requireDiskIO(t, err)
	var disks []DiskV1
	for i, base := range refs {
		_, c := publishPortable(t, "")
		c.Boot.Disks = []config.PortableDiskConfig{{Name: "other", PortableRootConfig: config.PortableRootConfig{Base: "file://absent.overlay@digest:" + publishTestSHA}}, {Name: "work", PortableRootConfig: config.PortableRootConfig{Base: top, BaseFromRefs: []string{base}}}}
		for _, d := range c.Boot.Disks {
			c.Mounts = append(c.Mounts, config.MountConfig{Type: "disk", Source: d.Name, Target: "/" + d.Name})
		}
		b, e := config.MarshalPortableSandboxConfig(c)
		requireDiskIO(t, e)
		eSrc, e := sandboxfile.BuildSource(publishSource(t, make([]byte, page)), nil, b)
		requireDiskIO(t, e)
		eRef, ePath, e := sink.AbsorbSandbox(ctx, eSrc)
		requireDiskIO(t, e)
		requireDiskIO(t, sink.CommitSandbox(ctx, eRef, ePath))
		ref := eRef
		if i == 1 {
			cfg, e := snapshot.MarshalConfig(&snapshot.Config{Version: 1, SandboxRef: eRef})
			requireDiskIO(t, e)
			sm, e := snapshotfile.BuildSource(publishSource(t, make([]byte, page)), []byte("{}"), []byte("{}"), cfg)
			requireDiskIO(t, e)
			sr, sp, e := sink.AbsorbSnapshot(ctx, sm)
			requireDiskIO(t, e)
			requireDiskIO(t, sink.CommitSnapshot(ctx, sr, sp))
			ref = sr
		}
		req := diskPublishInput{SourceRef: ref, SourceDir: src, DiskName: "work", Target: PublicationTarget{Kind: PublicationDirectory, Directory: dest}}
		if upload {
			req.Target = PublicationTarget{Kind: PublicationStore}
		}
		var out DiskV1
		if upload {
			result, e := st.publishTestDiskReport(ctx, req)
			requireDiskIO(t, e)
			out = result.Disk
			report, e := result.Report()
			requireDiskIO(t, e)
			requireReferenceSet(t, report.DiskRefs, out.Base, out.BaseFromRefs[0])
			publicTop, e := PublicRef(top)
			requireDiskIO(t, e)
			publicBase, e := PublicRef(base)
			requireDiskIO(t, e)
			if report.RemovedRefs == nil || len(report.RemovedRefs) != 0 {
				t.Fatalf("local removals: %v", report.RemovedRefs)
			}
			if publicTop == "" || publicBase == "" {
				t.Fatal("missing original local identities")
			}
		} else {
			out, e = st.publishTestDisk(ctx, req)
			requireDiskIO(t, e)
		}
		disks = append(disks, out)
		same, e := st.publishTestDisk(ctx, req)
		requireDiskIO(t, e)
		if same.Base != out.Base || !slices.Equal(same.BaseFromRefs, out.BaseFromRefs) {
			t.Fatal("second export changed reference")
		}
	}
	requireDiskIO(t, os.RemoveAll(src))
	// Independent tarstream layers may share the identical top, but the
	// distinct parent identities must survive in the complete disk graph.
	if slices.Equal(disks[0].BaseFromRefs, disks[1].BaseFromRefs) {
		t.Fatal("different disks reused the same parent graph")
	}
	for i, d := range disks {
		b := readExportedDisk(t, st, d, dest)
		if !bytes.Equal(b[:page], bytes.Repeat([]byte{'A' + byte(i)}, page)) || !bytes.Equal(b[page:2*page], data[page:2*page]) || !bytes.Equal(b[2*page:], make([]byte, page)) {
			t.Fatal("inherited, modified or explicit zero block changed")
		}
	}
}

func TestExportDiskCheckpointPinsOnlyNamedVersion(t *testing.T) {
	ctx := context.Background()
	f := newDiffCheckpointFixture(t)
	// Neither the E disk order nor the presence of an unselected local DIFF
	// may influence publication of data-b.
	slices.Reverse(f.cp.Disks)
	src, err := sandboxfile.BuildCheckpointSource(ctx, f.cfg, f.cp)
	requireDiskIO(t, err)
	sink := snapshot.NewFileSink(f.dir, "reordered", nil, false, nil)
	ref, path, err := sink.AbsorbSandbox(ctx, src)
	requireDiskIO(t, err)
	requireDiskIO(t, sink.CommitSandbox(ctx, ref, path))
	requireDiskIO(t, sink.Close())
	unselected := filepath.Join(f.dir, "diffs", "data-1.diff")
	requireDiskIO(t, os.Rename(unselected, unselected+".away"))
	mc, key := sourceBundleConfig(manifestcrypto.LocalOff)
	st, err := NewProcessStorageWithCustomerKey(mc, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, err)
	defer st.Close()
	// A later active write cannot change the selected committed version.
	_, err = f.stores[2].WriteAt(bytes.Repeat([]byte{9}, 4096), 0)
	requireDiskIO(t, err)
	for _, named := range []bool{false, true} {
		target := t.TempDir()
		req := diskPublishInput{SourceRef: path, DiskName: "data-b", Target: PublicationTarget{Kind: PublicationDirectory, Directory: target}}
		var locations config.RefLocations
		if named {
			locations = config.RefLocations{"out": target}
			req.Target = PublicationTarget{Kind: PublicationDirectory, Directory: target, Location: "out"}
		}
		var out DiskV1
		if named {
			result, e := st.publishTestDiskReport(ctx, req)
			requireDiskIO(t, e)
			out = result.Disk
			report, e := result.Report()
			requireDiskIO(t, e)
			requireReferenceSet(t, report.DiskRefs, out.Base)
			if len(report.RemovedRefs) != 0 {
				t.Fatalf("invented DIFF/source-root removal: %v", report.RemovedRefs)
			}
		} else {
			out, err = st.publishTestDisk(ctx, req)
			requireDiskIO(t, err)
		}
		b := readExportedDisk(t, st, out, target, locations)
		if !bytes.Equal(b[:4096], bytes.Repeat([]byte{3}, 4096)) {
			t.Fatalf("wrong checkpoint disk or version (named=%t)", named)
		}
	}
	requireDiskIO(t, os.Rename(unselected+".away", unselected))
	pins, err := st.PinDiffCheckpoints(ctx, f.dir, f.cp)
	requireDiskIO(t, err)
	requireDiskIO(t, pins.Close())
}
