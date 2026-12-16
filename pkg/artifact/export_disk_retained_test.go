package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

func exportDiskSource(t *testing.T, sink snapshot.ArtifactSink, disk config.PortableDiskConfig) (string, string) {
	t.Helper()
	_, cfg := publishPortable(t, "")
	cfg.Version = 2
	cfg.Boot.Disks = []config.PortableDiskConfig{disk}
	cfg.Mounts = []config.MountConfig{{Type: "disk", Source: disk.Name, Target: "/work"}}
	if disk.Slot != nil {
		cfg.Boot.DiskCapabilities = &config.DiskCapabilities{SlotV1: true}
	}
	body, err := config.MarshalPortableSandboxConfig(cfg)
	requireDiskIO(t, err)
	source, err := sandboxfile.BuildSource(publishSource(t, make([]byte, 4096)), nil, body)
	requireDiskIO(t, err)
	ref, path, err := sink.AbsorbSandbox(context.Background(), source)
	requireDiskIO(t, err)
	requireDiskIO(t, sink.CommitSandbox(context.Background(), ref, path))
	return ref, path
}

func TestExportDiskRetainsPublishedGraphWithoutStorageAccess(t *testing.T) {
	for _, destination := range []string{"local", "store", "named"} {
		t.Run(destination, func(t *testing.T) {
			ctx := context.Background()
			storage, err := NewProcessStorage(nil)
			requireDiskIO(t, err)
			defer storage.Close()
			probe := &retainedBundleRemoteProbe{}
			reader := storage.BorrowWithFetcher(probe)
			defer reader.Close()
			parents := []string{
				"file://parent.bundle@manifest:" + strings.Repeat("a", 64) + "@location:offline",
				"file://parent.overlay@digest:" + strings.Repeat("b", 64) + "@location:unmapped",
				"file://parent.overlay@hmac:" + strings.Repeat("c", 64) + "@location:wrong-key",
			}
			base := "manifest://" + strings.Repeat("d", 64)
			sourceDir := t.TempDir()
			sink := snapshot.NewFileSink(sourceDir, "source", nil, false, nil)
			defer sink.Close()
			ref, _ := exportDiskSource(t, sink, config.PortableDiskConfig{
				Name: "work", PureBlock: true, Slot: &config.DiskSlotConfig{},
				Binding:            &config.SlotBinding{ID: "binding", SourceID: "source", SizeBytes: 16384},
				PortableRootConfig: config.PortableRootConfig{Base: base, BaseFromRefs: parents},
			})
			output := filepath.Join(t.TempDir(), "unused")
			req := diskPublishInput{SourceRef: ref, SourceDir: sourceDir, DiskName: "work", Target: PublicationTarget{Kind: PublicationDirectory, Directory: output}}
			if destination != "local" {
				req.Target = PublicationTarget{Kind: PublicationStore}
			}
			if destination == "named" {
				req.Target = PublicationTarget{Kind: PublicationDirectory, Directory: output, Location: "output"}
			}
			var disk DiskV1
			if destination != "local" {
				result, e := reader.publishTestDiskReport(ctx, req)
				requireDiskIO(t, e)
				disk = result.Disk
				report, e := result.Report()
				requireDiskIO(t, e)
				requireReferenceSet(t, report.DiskRefs, append([]string{base}, parents...)...)
				if !report.Refs || report.RemovedRefs == nil || len(report.RemovedRefs) != 0 {
					t.Fatalf("all-retained report: %+v", report)
				}
			} else {
				disk, err = reader.publishTestDisk(ctx, req)
				requireDiskIO(t, err)
			}
			requireDiskIO(t, disk.Validate())
			if disk.Base != base || !slices.Equal(disk.BaseFromRefs, parents) || *disk.Size != 16384 {
				t.Fatalf("published graph changed: %+v", disk)
			}
			if probe.calls != 0 {
				t.Fatalf("retained remote source opened %d times", probe.calls)
			}
			if _, err := os.Stat(output); !os.IsNotExist(err) {
				t.Fatalf("all-retained graph created output: %v", err)
			}
		})
	}
}

func TestExportDiskMaterializesOnlyPrivateLayers(t *testing.T) {
	for _, named := range []bool{false, true} {
		t.Run(fmt.Sprintf("named=%t", named), func(t *testing.T) {
			testExportDiskMaterializesOnlyPrivateLayers(t, named)
		})
	}
}

func testExportDiskMaterializesOnlyPrivateLayers(t *testing.T, named bool) {
	t.Helper()
	ctx := context.Background()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, err)
	defer storage.Close()
	const page = 4096
	parentDir, sourceDir, output := t.TempDir(), t.TempDir(), t.TempDir()
	parent := testRefOverlay(t, parentDir, "parents", nil, bytes.Repeat([]byte{'P'}, 2*page)).String()
	sink := snapshot.NewFileSink(sourceDir, "source", nil, false, nil)
	defer sink.Close()
	data := make([]byte, 4*page)
	copy(data[page:], bytes.Repeat([]byte{'T'}, page))
	top, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(data), []sparse.Extent{{Offset: 0, Size: page}, {Offset: 3 * page, Size: page}})
	requireDiskIO(t, err)
	ref, _ := exportDiskSource(t, sink, config.PortableDiskConfig{Name: "work", PureBlock: true, PortableRootConfig: config.PortableRootConfig{Base: top, BaseFromRefs: []string{parent}}})
	// The exporter has no mapping for the immutable parent. Only the private
	// top can be opened; its metadata provides capacity for this ordinary disk.
	req := diskPublishInput{SourceRef: ref, SourceDir: sourceDir, DiskName: "work", Target: PublicationTarget{Kind: PublicationDirectory, Directory: output}}
	locations := config.RefLocations{"parents": parentDir}
	if named {
		req.Target = PublicationTarget{Kind: PublicationStore}
		req.Target = PublicationTarget{Kind: PublicationDirectory, Directory: output, Location: "output"}
		locations["output"] = output
	}
	disk, err := storage.publishTestDisk(ctx, req)
	requireDiskIO(t, err)
	if !slices.Equal(disk.BaseFromRefs, []string{parent}) {
		t.Fatalf("retained parent changed: %+v", disk)
	}
	base, err := manifest.ParseRef(disk.Base)
	requireDiskIO(t, err)
	path, err := locations.ResolveFile(base, output)
	requireDiskIO(t, err)
	if filepath.Dir(path) != output || filepath.Ext(base.Path) != ".overlay" || named && base.Location != "output" {
		t.Fatalf("new top was not published to the selected output: %s", disk.Base)
	}
	files, err := os.ReadDir(output)
	requireDiskIO(t, err)
	if len(files) != 1 {
		t.Fatalf("materialized %d files, want only the inherited private top tarstream", len(files))
	}
	requireDiskIO(t, os.RemoveAll(sourceDir))
	got := readExportedDisk(t, storage, disk, output, locations)
	want := bytes.Clone(data)
	copy(want, bytes.Repeat([]byte{'P'}, page))
	if !bytes.Equal(got, want) {
		t.Fatal("mixed graph changed inherited, modified, explicit-zero or short-parent bytes")
	}
}

func TestExportDiskRetainsSelectedNamedBundleWithoutReadingPayload(t *testing.T) {
	for _, borrowed := range []bool{false, true} {
		t.Run(fmt.Sprintf("borrowed=%t", borrowed), func(t *testing.T) {
			testExportDiskRetainsSelectedNamedBundle(t, borrowed, false)
		})
	}
}

func TestExportDiskReportSelectedNamedBundle(t *testing.T) {
	for _, borrowed := range []bool{false, true} {
		t.Run(fmt.Sprintf("borrowed=%t", borrowed), func(t *testing.T) { testExportDiskRetainsSelectedNamedBundle(t, borrowed, true) })
	}
}

func testExportDiskRetainsSelectedNamedBundle(t *testing.T, borrowed, withReport bool) {
	t.Helper()
	ctx := context.Background()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, err)
	defer storage.Close()
	parentDir, sourceDir, output := t.TempDir(), t.TempDir(), t.TempDir()
	parent, parentPath := overlayBundleFixture(t, cfg, storage, parentDir)
	original, err := os.ReadFile(parentPath)
	requireDiskIO(t, err)
	corrupted := bytes.Clone(original)
	corruptBundleChunk(t, corrupted)
	requireDiskIO(t, os.WriteFile(parentPath, corrupted, 0o644))
	named := "file://" + filepath.Base(parentPath) + "@location:parents"
	admission, err := cfg.WriteAdmission(ctx)
	requireDiskIO(t, err)
	sink, err := snapshot.NewPlannedBundleSink(sourceDir, "source", cfg, storage.CustomerKeyFunc(), admission, []string{named}, nil)
	requireDiskIO(t, err)
	defer sink.Close()
	data := make([]byte, 8192)
	copy(data[4096:], bytes.Repeat([]byte{'T'}, 4096))
	top, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(data), []sparse.Extent{{Offset: 0, Size: 4096}})
	requireDiskIO(t, err)
	root, _ := exportDiskSource(t, sink, config.PortableDiskConfig{Name: "work", PureBlock: true, PortableRootConfig: config.PortableRootConfig{Base: top, BaseFromRefs: []string{parent}}})
	requireDiskIO(t, sink.Close())
	rootKey, err := manifest.ParseKeyRef(root)
	requireDiskIO(t, err)
	sourcePath := filepath.Join(sourceDir, manifest.HexKey(rootKey)+".bundle")
	locations := config.RefLocations{"parents": parentDir}
	reader, sourceRef := storage, sourcePath
	if borrowed {
		bundle, err := storage.OpenFileWithLocations(ctx, sourcePath, manifest.Ref{Scheme: manifest.RefSchemeFile, Path: sourcePath}, locations)
		requireDiskIO(t, err)
		defer bundle.Close()
		reader, sourceRef = storage.BorrowWithFetcher(bundle.ScopedFetcher()), root
		defer reader.Close()
	}
	req := diskPublishInput{SourceRef: sourceRef, DiskName: "work", RefLocations: locations, Target: PublicationTarget{Kind: PublicationDirectory, Directory: output}}
	var disk DiskV1
	if withReport {
		req.Target = PublicationTarget{Kind: PublicationDirectory, Directory: output, Location: "output"}
		result, e := reader.publishTestDiskReport(ctx, req)
		requireDiskIO(t, e)
		disk = result.Disk
		report, e := result.Report()
		requireDiskIO(t, e)
		requireReferenceSet(t, report.DiskRefs, append([]string{disk.Base}, disk.BaseFromRefs...)...)
		wantRemoved := 0 // Both direct and borrowed unlocated Bundle sources are local.
		if len(report.RemovedRefs) != wantRemoved {
			t.Fatalf("selected Bundle delta=%v", report.RemovedRefs)
		}
		locations["output"] = output
	} else {
		disk, err = reader.publishTestDisk(ctx, req)
		requireDiskIO(t, err)
	}
	parentKey, err := manifest.ParseKeyRef(parent)
	requireDiskIO(t, err)
	wantParent := bundleMemberRef(named, parentKey)
	if !slices.Equal(disk.BaseFromRefs, []string{wantParent}) {
		t.Fatalf("selected named Bundle binding lost: %+v, want %s", disk, wantParent)
	}
	if _, err := os.Stat(filepath.Join(output, filepath.Base(parentPath))); !os.IsNotExist(err) {
		t.Fatalf("named parent was copied: %v", err)
	}
	// A consumer still needs the selected parent's authentic data. Restoring
	// those bytes, then deleting only the source sandbox, makes the disk usable.
	requireDiskIO(t, os.WriteFile(parentPath, original, 0o644))
	requireDiskIO(t, os.RemoveAll(sourceDir))
	got := readExportedDisk(t, storage, disk, output, locations)
	copy(data, bytes.Repeat([]byte{0x39}, 4096))
	if !bytes.Equal(got, data) {
		t.Fatal("named parent inheritance changed")
	}
}

func TestExportDiskLocalLayersFromBorrowedBundle(t *testing.T) {
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, err)
	defer storage.Close()
	reader, root, sourceDir := borrowedDiskBundle(t, storage)
	output := t.TempDir()
	disk, err := reader.publishTestDisk(context.Background(), diskPublishInput{SourceRef: root, DiskName: "work", Target: PublicationTarget{Kind: PublicationDirectory, Directory: output}})
	requireDiskIO(t, err)
	requireDiskIO(t, os.RemoveAll(sourceDir))
	got := readExportedDisk(t, storage, disk, output)
	if !bytes.Equal(got[:4096], bytes.Repeat([]byte{'P'}, 4096)) || !bytes.Equal(got[4096:], bytes.Repeat([]byte{'T'}, 4096)) {
		t.Fatal("private Bundle was mistaken for published Store content")
	}
}

func TestExportDiskTransformsPublishedLegacySandboxLayer(t *testing.T) {
	ctx := context.Background()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, err)
	defer storage.Close()
	parentDir, sourceDir := t.TempDir(), t.TempDir()
	raw, _ := testRefSandbox(t, parentDir, "", nil)
	parent := locatedTestRef(t, raw, "parents").String()
	sink := snapshot.NewFileSink(sourceDir, "source", nil, false, nil)
	defer sink.Close()
	ref, _ := exportDiskSource(t, sink, config.PortableDiskConfig{Name: "work", PortableRootConfig: config.PortableRootConfig{Base: parent}})
	output := t.TempDir()
	disk, err := storage.publishTestDisk(ctx, diskPublishInput{SourceRef: ref, SourceDir: sourceDir, DiskName: "work", RefLocations: config.RefLocations{"parents": parentDir}, Target: PublicationTarget{Kind: PublicationDirectory, Directory: output}})
	requireDiskIO(t, err)
	if disk.Base == parent || *disk.Size != 8192 {
		t.Fatalf("legacy Sandbox bytes retained as pure disk: %+v", disk)
	}
	requireDiskIO(t, os.RemoveAll(parentDir))
	requireDiskIO(t, os.RemoveAll(sourceDir))
	if !bytes.Equal(readExportedDisk(t, storage, disk, output), bytes.Repeat([]byte{7}, 8192)) {
		t.Fatal("legacy Sandbox payload conversion changed disk content")
	}
}

func TestManagedLiveDiskRetainedBaseProjection(t *testing.T) {
	ctx := context.Background()
	dir, parents := t.TempDir(), t.TempDir()
	base := testRefOverlay(t, parents, "shared", nil, bytes.Repeat([]byte{1}, 16384)).String()
	sink := snapshot.NewFileSink(dir, "local", nil, false, nil)
	defer sink.Close()
	lower, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(make([]byte, 8192)), nil)
	requireDiskIO(t, err)
	_, path := exportDiskSource(t, sink, config.PortableDiskConfig{
		Name: "work", PureBlock: true,
		PortableRootConfig: config.PortableRootConfig{Base: base, BaseFromRefs: []string{lower}},
	})
	p := liveTestPublisher(t)
	p.locations = config.RefLocations{"shared": parents}
	full, err := p.PlanCheckpointLive(ctx, FrozenPublishSource{Reference: path}, "owner", "cp")
	requireDiskIO(t, err)
	frozen, err := full.Checkpoint()
	requireDiskIO(t, err)
	requireDiskIO(t, full.Close())
	d, r, err := frozen.SelectDisk("work")
	requireDiskIO(t, err)
	if d.Size == nil || *d.Size != 16384 || d.Base != base || len(r.LiveRefs) != 1 || len(d.BaseFromRefs) != 1 || d.BaseFromRefs[0] != r.LiveRefs[0] {
		t.Fatalf("retained top or Live parent lost: %+v %+v", d, r)
	}
	selected, err := p.PlanCheckpointLive(ctx, FrozenPublishSource{Reference: path, DiskName: "work"}, "owner", "cp")
	requireDiskIO(t, err)
	defer selected.Close()
	if d.Identity() != selected.Disk.Identity() || !slices.Equal(r.LiveRefs, selected.References()) {
		t.Fatal("reopened disk differs from frozen projection")
	}
}

func TestManagedLiveDiskPortableOnlyStaysOffline(t *testing.T) {
	ctx := context.Background()
	base := "file://retained.overlay@digest:" + strings.Repeat("c", 64) + "@location:unmapped"
	sink := snapshot.NewFileSink(t.TempDir(), "local", nil, false, nil)
	defer sink.Close()
	_, path := exportDiskSource(t, sink, config.PortableDiskConfig{
		Name: "work", PureBlock: true, PortableRootConfig: config.PortableRootConfig{Base: base},
	})
	full, err := liveTestPublisher(t).PlanCheckpointLive(ctx, FrozenPublishSource{Reference: path}, "owner", "cp")
	requireDiskIO(t, err)
	frozen, err := full.Checkpoint()
	requireDiskIO(t, err)
	requireDiskIO(t, full.Close())
	d, r, err := frozen.SelectDisk("work")
	requireDiskIO(t, err)
	requireDiskIO(t, d.Validate())
	if r.Live || d.Size != nil || d.Base != base {
		t.Fatal("portable disk requires no Live service or asserted size")
	}
}

func TestManagedLiveDiskUnwrapsRetainedLegacySandbox(t *testing.T) {
	for _, parent := range []bool{false, true} {
		t.Run(fmt.Sprintf("parent=%t", parent), func(t *testing.T) {
			ctx := t.Context()
			dir, shared := t.TempDir(), t.TempDir()
			ref, _ := testRefSandbox(t, shared, "", nil)
			wrapped := locatedTestRef(t, ref, "shared").String()
			sink := snapshot.NewFileSink(dir, "local", nil, false, nil)
			defer sink.Close()
			d := config.PortableDiskConfig{Name: "work", PortableRootConfig: config.PortableRootConfig{Base: wrapped}}
			if parent {
				top, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(make([]byte, 16384)), nil)
				requireDiskIO(t, err)
				d.Base, d.BaseFromRefs = top, []string{wrapped}
			}
			_, path := exportDiskSource(t, sink, d)
			p := liveTestPublisher(t)
			p.locations = config.RefLocations{"shared": shared}
			src := FrozenPublishSource{Reference: path}
			full, err := p.PlanCheckpointLive(ctx, src, "owner", "cp")
			requireDiskIO(t, err)
			frozen, err := full.Checkpoint()
			requireDiskIO(t, err)
			requireDiskIO(t, full.Close())
			raw, err := json.Marshal(frozen)
			requireDiskIO(t, err)
			var restored LiveCheckpoint
			requireDiskIO(t, json.Unmarshal(raw, &restored))
			disk, report, err := restored.SelectDisk(d.Name)
			requireDiskIO(t, err)
			src.DiskName = d.Name
			selected, err := p.PlanCheckpointLive(ctx, src, "owner", "cp")
			requireDiskIO(t, err)
			defer selected.Close()
			if !slices.Contains(frozen.Report.SandboxRefs, wrapped) || disk.Identity() != selected.Disk.Identity() || disk.Size == nil || *disk.Size != *selected.Disk.Size || !reflect.DeepEqual(report, selected.DiskReport) {
				t.Fatalf("legacy projection differs on reopen: %+v / %+v; %+v / %+v", disk, *selected.Disk, report, selected.DiskReport)
			}
			key := disk.Base
			if parent {
				key = disk.BaseFromRefs[0]
			}
			object, ok := selected.owner.objects[key]
			if !ok || object.source.Size() != 8192 || slices.Contains(frozen.Report.LiveRefs, key) {
				t.Fatal("disk-only payload must exclude the legacy metadata and stay out of whole-E inventory")
			}
			var b [1]byte
			_, err = object.source.ReadAt(ctx, b[:], 8191)
			requireDiskIO(t, err)
			if b[0] != 7 {
				t.Fatal("unexpected legacy payload")
			}
		})
	}
}

func TestManagedLiveOfflineLegacyDiskIsNotABlockRecipe(t *testing.T) {
	ctx := t.Context()
	sink := snapshot.NewFileSink(t.TempDir(), "local", nil, false, nil)
	defer sink.Close()
	base := "file://legacy.sandbox@digest:" + strings.Repeat("c", 64) + "@location:unmapped"
	_, path := exportDiskSource(t, sink, config.PortableDiskConfig{
		Name: "work", PortableRootConfig: config.PortableRootConfig{Base: base},
	})
	full, err := liveTestPublisher(t).PlanCheckpointLive(ctx, FrozenPublishSource{Reference: path}, "owner", "cp")
	requireDiskIO(t, err)
	defer full.Close()
	frozen, err := full.Checkpoint()
	requireDiskIO(t, err)
	if _, _, err := frozen.SelectDisk("work"); !errors.Is(err, ErrDiskLayout) || !slices.Contains(frozen.Report.SandboxRefs, base) {
		t.Fatal("unreadable legacy E must remain a whole-E dependency only")
	}
}
