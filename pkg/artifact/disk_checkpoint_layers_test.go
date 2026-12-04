package artifact

import (
	"bytes"
	"path/filepath"
	"slices"
	"testing"

	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
)

const checkpointLayerPage = 4096

func boundLayeredDisk(refs []string, size int64) config.PortableDiskConfig {
	return config.PortableDiskConfig{
		Name: "work", PureBlock: true, Slot: &config.DiskSlotConfig{},
		Binding:            &config.SlotBinding{ID: "binding", SourceID: "source", SizeBytes: size},
		PortableRootConfig: config.PortableRootConfig{Base: refs[0], BaseFromRefs: refs[1:]},
	}
}

func publishLayeredDiskCheckpoint(t *testing.T, storage *ProcessStorage, state string, refs []string, locations config.RefLocations) (DiskExportResult, string) {
	t.Helper()
	ctx := t.Context()
	const size = 5 * checkpointLayerPage
	disk := boundLayeredDisk(refs, size)
	owner, err := diffstore.LockDirectory(state)
	requireDiskIO(t, err)
	defer owner.Close()
	store, err := diffstore.Create(filepath.Join(state, "diffs", "work.diff"), diffstore.Options{
		DiffID: "work", BaseID: DiffCheckpointBaseID(disk.PortableRootConfig), LogicalSize: size,
	})
	requireDiskIO(t, err)
	defer store.Close()
	_, err = store.WriteAt(make([]byte, checkpointLayerPage), checkpointLayerPage)
	requireDiskIO(t, err)
	_, err = store.WriteAt(bytes.Repeat([]byte{'T'}, checkpointLayerPage), 2*checkpointLayerPage)
	requireDiskIO(t, err)
	requireDiskIO(t, store.Checkpoint(ctx, "frozen"))
	path, err := WriteDiskCheckpoint(owner, nil, "fixture", "frozen", "work", size, disk, locations)
	requireDiskIO(t, err)
	output := t.TempDir()
	result, err := storage.PublishDisk(ctx, PublishDiskRequest{
		Source: FrozenPublishSource{Reference: path},
		Target: PublicationTarget{Kind: PublicationDirectory, Directory: output},
	})
	requireDiskIO(t, err)
	return result, output
}

func TestSingleDiskCheckpointParentLayers(t *testing.T) {
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, err)
	defer storage.Close()
	const page = checkpointLayerPage
	parents := t.TempDir()
	locations := config.RefLocations{"parents": parents}
	// Only the oldest parent covers page 3. A read there after compaction
	// proves the short newer parents remain transparent past their EOF.
	var refs []string
	for i := 0; i <= config.MaxPortableLayerRefs; i++ {
		size := page
		if i == config.MaxPortableLayerRefs {
			size = 4 * page
		}
		ref := testRefOverlay(t, parents, "parents", nil, bytes.Repeat([]byte{byte(i + 1)}, size))
		refs = append(refs, ref.String())
	}

	t.Run("retain at limit without mapped parents", func(t *testing.T) {
		retained := refs[:config.MaxPortableLayerRefs]
		result, output := publishLayeredDiskCheckpoint(t, storage, t.TempDir(), retained, nil)
		if !slices.Equal(result.Disk.BaseFromRefs, retained) || len(result.RemovedRefs) != 0 {
			t.Fatalf("changed retained parents: %+v", result)
		}
		want := make([]byte, 5*page)
		copy(want, bytes.Repeat([]byte{1}, page))
		copy(want[2*page:], bytes.Repeat([]byte{'T'}, page))
		if !bytes.Equal(readExportedDisk(t, storage, result.Disk, output, locations), want) {
			t.Fatal("published disk lost the retained parents or checkpoint data")
		}
	})

	t.Run("compact one past limit", func(t *testing.T) {
		result, output := publishLayeredDiskCheckpoint(t, storage, t.TempDir(), refs, locations)
		if len(result.Disk.BaseFromRefs) != 0 {
			t.Fatalf("expected one compacted layer, got %+v", result.Disk)
		}
		requireReferenceSet(t, result.RemovedRefs, refs...)
		want := make([]byte, 5*page)
		copy(want, bytes.Repeat([]byte{1}, page))
		copy(want[2*page:], bytes.Repeat([]byte{'T'}, page))
		copy(want[3*page:], bytes.Repeat([]byte{byte(len(refs))}, page))
		if !bytes.Equal(readExportedDisk(t, storage, result.Disk, output), want) {
			t.Fatal("compaction changed ordered inheritance, explicit zero, checkpoint data, or extended tail")
		}
	})

	t.Run("short private parent after growth", func(t *testing.T) {
		state := t.TempDir()
		parent := testRefOverlay(t, state, "", nil, bytes.Repeat([]byte{'P'}, 2*page))
		result, output := publishLayeredDiskCheckpoint(t, storage, state, []string{parent.String()}, nil)
		want := make([]byte, 5*page)
		copy(want, bytes.Repeat([]byte{'P'}, page))
		copy(want[2*page:], bytes.Repeat([]byte{'T'}, page))
		if !bytes.Equal(readExportedDisk(t, storage, result.Disk, output), want) {
			t.Fatal("short private parent changed checkpoint capacity or data")
		}
	})
}

func TestCaptureBoundDiskWithShortParent(t *testing.T) {
	const page = checkpointLayerPage
	storage, err := NewProcessStorage(nil)
	requireDiskIO(t, err)
	defer storage.Close()
	state := t.TempDir()
	parent := testRefOverlay(t, state, "", nil, bytes.Repeat([]byte{'P'}, page))
	content := bytes.Repeat([]byte{'T'}, 2*page)
	upper, err := sparse.NewSource(bytes.NewReader(content), uint64(len(content)), []sparse.Extent{{Offset: 0, Size: page}})
	requireDiskIO(t, err)
	output := t.TempDir()
	result, err := storage.CaptureDisk(t.Context(), DiskCaptureSource{
		Upper: upper, Disk: boundLayeredDisk([]string{parent.String()}, int64(len(content))), Directory: state,
	}, LocalCaptureTarget{Directory: output})
	requireDiskIO(t, err)
	want := bytes.Repeat([]byte{'P'}, page)
	want = append(want, content[page:]...)
	if !bytes.Equal(readExportedDisk(t, storage, result.Disk, output), want) {
		t.Fatal("bound disk capture lost the short parent or the extended upper")
	}
}
