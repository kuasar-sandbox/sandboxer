package artifact

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
func readExportedDisk(t *testing.T, st *ProcessStorage, d DiskV1, locations ...config.RefLocations) []byte {
	t.Helper()
	ctx := context.Background()
	requireDiskIO(t, d.Validate())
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
	err = publisher.withDiskTable(ctx, ExportDiskRequest{SourceRef: rootRef}, func(cfg *config.PortableSandboxConfig, cp *sandboxfile.Checkpoint, scope publishScope) error {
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
	disk, err := reader.ExportDisk(context.Background(), ExportDiskRequest{SourceRef: rootRef, DiskName: "work", Upload: true})
	requireDiskIO(t, err)
	requireDiskIO(t, os.RemoveAll(sourceDir))
	const page = 4096
	got := readExportedDisk(t, storage, disk)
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
	disk, err := reader.ExportDisk(context.Background(), ExportDiskRequest{
		SourceRef: rootRef, DiskName: "work", Upload: true,
		ToRefLocation: config.RefLocations{"workspace": targetDir}, RefLocations: locations,
	})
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
	got := readExportedDisk(t, storage, disk, config.RefLocations{"workspace": targetDir})
	const page = 4096
	if !bytes.Equal(got[:page], bytes.Repeat([]byte{'P'}, page)) || !bytes.Equal(got[page:], bytes.Repeat([]byte{'T'}, page)) {
		t.Fatal("named export lost inherited or written data")
	}
}

func TestExportDiskRejectsInvalidNamedDestinationBeforeSourceIO(t *testing.T) {
	storage, err := NewProcessStorage(nil)
	requireDiskIO(t, err)
	defer storage.Close()
	target := filepath.Join(t.TempDir(), "unused")
	for _, tc := range []struct {
		name, want string
		change     func(*ExportDiskRequest)
	}{
		{"without-upload", "with upload", func(r *ExportDiskRequest) { r.Upload, r.OutputDir = false, target }},
		{"with-output", "exactly one destination", func(r *ExportDiskRequest) { r.OutputDir = target }},
		{"multiple", "one target", func(r *ExportDiskRequest) { r.ToRefLocation["other"] = target }},
		{"empty-name", "name is required", func(r *ExportDiskRequest) { r.ToRefLocation = config.RefLocations{"": target} }},
		{"invalid-name", "location", func(r *ExportDiskRequest) { r.ToRefLocation = config.RefLocations{"../bad": target} }},
		{"relative-directory", "must be absolute", func(r *ExportDiskRequest) { r.ToRefLocation["out"] = "relative" }},
		{"conflicting-input", "conflicts with input", func(r *ExportDiskRequest) { r.RefLocations = config.RefLocations{"out": target + "-other"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := ExportDiskRequest{SourceRef: "/missing-source.sandbox", DiskName: "work", Upload: true, ToRefLocation: config.RefLocations{"out": target}}
			tc.change(&req)
			_, err := storage.ExportDisk(context.Background(), req)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q before opening source", err, tc.want)
			}
			if _, err := os.Stat(target); !os.IsNotExist(err) {
				t.Fatalf("invalid request created target: %v", err)
			}
		})
	}
}

// Shared directory publication computes a stable identity before writing the
// final file. The immutable source permits that bounded second pass without a
// complete temporary carrier.
type identityDiskStream struct {
	sparse.Source
	read   uint64
	closed bool
}

func (s *identityDiskStream) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	n, err := s.Source.ReadAt(ctx, b, off)
	s.read += uint64(n)
	return n, err
}

func (s *identityDiskStream) RunAt(off, limit uint64) (sparse.Run, error) {
	run, err := s.Source.RunAt(off, limit)
	if err != nil {
		return nil, err
	}
	return identityDiskRun{Run: run, source: s}, nil
}

func (s *identityDiskStream) Close() error { s.closed = true; return nil }

type identityDiskRun struct {
	sparse.Run
	source *identityDiskStream
}

func (r identityDiskRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	return r.source.ReadAt(ctx, b, r.Offset()+off)
}

func TestExportDiskLocalDestinationComputesIdentityWithoutStaging(t *testing.T) {
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, err)
	defer storage.Close()
	want := bytes.Repeat([]byte{0x73}, 3*4096)
	stream := &identityDiskStream{Source: publishSource(t, want)}
	disk, err := storage.publishSavedDisk(context.Background(), ExportDiskRequest{OutputDir: t.TempDir()}, []savedDiskLayer{{Stream: stream, size: uint64(len(want))}})
	requireDiskIO(t, err)
	if !stream.closed || stream.read != 2*uint64(len(want)) {
		t.Fatalf("source did not complete its identity/write passes and close: %+v", stream)
	}
	if !bytes.Equal(readExportedDisk(t, storage, disk), want) {
		t.Fatal("shared-directory local output changed payload")
	}
}

// namedDiskAuditStream retains arbitrary-offset reads from an immutable source
// and checks the output while encoding is in progress, not just after cleanup.
type namedDiskAuditStream struct {
	sparse.Source
	directory string
	closed    bool
}

func (s *namedDiskAuditStream) checkOutput() error {
	entries, err := os.ReadDir(s.directory)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasPrefix(name, "disk-") || len(name) != len("disk-")+64+len(".bundle") || !strings.HasSuffix(name, ".bundle") {
			return fmt.Errorf("named disk publication created temporary output %q", name)
		}
	}
	return nil
}

func (s *namedDiskAuditStream) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if err := s.checkOutput(); err != nil {
		return 0, err
	}
	return s.Source.ReadAt(ctx, b, off)
}

func (s *namedDiskAuditStream) RunAt(off, limit uint64) (sparse.Run, error) {
	if err := s.checkOutput(); err != nil {
		return nil, err
	}
	run, err := s.Source.RunAt(off, limit)
	if err != nil {
		return nil, err
	}
	return namedDiskAuditRun{Run: run, source: s}, nil
}

func (s *namedDiskAuditStream) Close() error { s.closed = true; return nil }

type namedDiskAuditRun struct {
	sparse.Run
	source *namedDiskAuditStream
}

func (r namedDiskAuditRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if err := r.source.checkOutput(); err != nil {
		return 0, err
	}
	return r.Run.ReadAt(ctx, b, off)
}

func TestExportDiskNamedDestinationWritesOnlyFinalBundle(t *testing.T) {
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, err)
	defer storage.Close()
	want := bytes.Repeat([]byte{0x73}, 3*4096)
	directory := t.TempDir()
	stream := &namedDiskAuditStream{Source: publishSource(t, want), directory: directory}
	target := config.RefLocations{"out": directory}
	disk, err := storage.publishSavedDisk(context.Background(), ExportDiskRequest{Upload: true, ToRefLocation: target, Mode: "bundle"}, []savedDiskLayer{{Stream: stream, size: uint64(len(want))}})
	requireDiskIO(t, err)
	if !stream.closed {
		t.Fatal("publication did not close the source")
	}
	if !bytes.Equal(readExportedDisk(t, storage, disk, target), want) {
		t.Fatal("named publication changed payload")
	}
}

func TestExportDiskNamedDestinationReusesLocalBundle(t *testing.T) {
	for _, policy := range []manifestcrypto.LocalPolicy{manifestcrypto.LocalOff, manifestcrypto.LocalRequired} {
		t.Run(string(policy), func(t *testing.T) {
			ctx := context.Background()
			cfg, key := sourceBundleConfig(policy)
			storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
			requireDiskIO(t, err)
			defer storage.Close()
			const page = 4096
			topBytes := bytes.Repeat([]byte{'T'}, 2*page)
			top, err := sparse.NewSource(bytes.NewReader(topBytes), uint64(len(topBytes)), []sparse.Extent{{Offset: 0, Size: page}})
			requireDiskIO(t, err)
			parent := publishSource(t, bytes.Repeat([]byte{'P'}, 2*page))
			sources := []sparse.Source{top, parent}
			directory := t.TempDir()
			// Create the pre-existing file with the unchanged local BundleSink,
			// rather than another invocation of the new shared-directory writer.
			sink, err := snapshot.NewBundleSink(ctx, directory, "disk", cfg, storage.CustomerKeyFunc(), nil)
			requireDiskIO(t, err)
			defer sink.Close()
			var oldRefs []string
			for _, source := range sources {
				ref, _, err := sink.AbsorbOverlaySource(ctx, source)
				requireDiskIO(t, err)
				oldRefs = append(oldRefs, ref)
			}
			oldPath, err := sink.CommitDisk(ctx, oldRefs)
			requireDiskIO(t, err)
			requireDiskIO(t, sink.Close())
			before, err := os.Stat(oldPath)
			requireDiskIO(t, err)
			var layers []savedDiskLayer
			for _, source := range sources {
				layers = append(layers, savedDiskLayer{Stream: &sourceBundleStream{Source: source}, size: source.Size()})
			}
			target := config.RefLocations{"out": directory}
			disk, err := storage.publishSavedDisk(ctx, ExportDiskRequest{Upload: true, ToRefLocation: target, Mode: "bundle"}, layers)
			requireDiskIO(t, err)
			publishedRefs := append([]string{disk.Base}, disk.BaseFromRefs...)
			if len(publishedRefs) != len(oldRefs) {
				t.Fatalf("published %d layers, want %d", len(publishedRefs), len(oldRefs))
			}
			for i, raw := range publishedRefs {
				old, err := manifest.ParseRef(oldRefs[i])
				requireDiskIO(t, err)
				want := (manifest.Ref{Scheme: manifest.RefSchemeFile, Path: filepath.Base(oldPath), DigestScheme: "manifest", Digest: old.Path, Location: "out"}).String()
				if raw != want {
					t.Fatalf("layer %d changed its Bundle name or selector: got %q, want %q", i, raw, want)
				}
			}
			after, err := os.Stat(oldPath)
			requireDiskIO(t, err)
			if !os.SameFile(before, after) {
				t.Fatal("named publication replaced the existing Bundle")
			}
			entries, err := os.ReadDir(directory)
			requireDiskIO(t, err)
			if len(entries) != 1 || entries[0].Name() != filepath.Base(oldPath) {
				t.Fatalf("named publication left additional files: %v", entries)
			}
			want := append(bytes.Repeat([]byte{'P'}, page), topBytes[page:]...)
			if !bytes.Equal(readExportedDisk(t, storage, disk, target), want) {
				t.Fatal("reused Bundle lost inherited or written data")
			}
		})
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
		req := ExportDiskRequest{SourceRef: ref, SourceDir: src, DiskName: "work", OutputDir: dest}
		if upload {
			req.OutputDir = ""
			req.Upload = true
		}
		var out DiskV1
		if upload {
			result, e := st.ExportDiskWithReport(ctx, req)
			requireDiskIO(t, e)
			out = result.Disk
			report, e := result.Report()
			requireDiskIO(t, e)
			requireReferenceSet(t, report.DiskRefs, out.Base, out.BaseFromRefs[0])
			if report.RemovedRefs == nil || len(report.RemovedRefs) != 0 {
				t.Fatalf("private disk layers entered removedRefs: %v", report.RemovedRefs)
			}
		} else {
			out, e = st.ExportDisk(ctx, req)
			requireDiskIO(t, e)
		}
		disks = append(disks, out)
		same, e := st.ExportDisk(ctx, req)
		requireDiskIO(t, e)
		if same.Base != out.Base || !slices.Equal(same.BaseFromRefs, out.BaseFromRefs) {
			t.Fatal("second export changed reference")
		}
	}
	requireDiskIO(t, os.RemoveAll(src))
	// Separate inherited tarstream layers may share the top identity; their
	// distinct parents must remain in each complete graph.
	if slices.Equal(disks[0].BaseFromRefs, disks[1].BaseFromRefs) {
		t.Fatal("different disks reused the same parent graph")
	}
	for i, d := range disks {
		b := readExportedDisk(t, st, d)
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
		req := ExportDiskRequest{SourceRef: path, DiskName: "data-b", OutputDir: target}
		var locations config.RefLocations
		if named {
			locations = config.RefLocations{"out": target}
			req.OutputDir, req.Upload, req.ToRefLocation = "", true, locations
		}
		var out DiskV1
		if named {
			result, e := st.ExportDiskWithReport(ctx, req)
			requireDiskIO(t, e)
			out = result.Disk
			report, e := result.Report()
			requireDiskIO(t, e)
			requireReferenceSet(t, report.DiskRefs, out.Base)
			if len(report.RemovedRefs) != 0 {
				t.Fatalf("invented DIFF/source-root removal: %v", report.RemovedRefs)
			}
		} else {
			out, err = st.ExportDisk(ctx, req)
			requireDiskIO(t, err)
		}
		b := readExportedDisk(t, st, out, locations)
		if !bytes.Equal(b[:4096], bytes.Repeat([]byte{3}, 4096)) {
			t.Fatalf("wrong checkpoint disk or version (named=%t)", named)
		}
	}
	requireDiskIO(t, os.Rename(unselected+".away", unselected))
	pins, err := st.PinDiffCheckpoints(ctx, f.dir, f.cp)
	requireDiskIO(t, err)
	requireDiskIO(t, pins.Close())
}
