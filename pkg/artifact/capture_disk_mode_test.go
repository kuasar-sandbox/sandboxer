package artifact

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

func TestCaptureDiskInheritsParentCarrier(t *testing.T) {
	for _, parentMode := range []string{"local", "bundle"} {
		for _, mode := range []string{"local", "bundle"} {
			for _, state := range []struct {
				name  string
				bound bool
				size  int64
			}{{"static", false, 8192}, {"bound-slot", true, 8192}, {"grown-slot", true, 12288}} {
				t.Run(fmt.Sprintf("parent-%s/mode-%s/%s", parentMode, mode, state.name), func(t *testing.T) {
					st := modeStorage(t)
					input, output := t.TempDir(), t.TempDir()
					parent := modeSource(t, st, input, parentMode, RoleOverlay, publishSource(t, bytes.Repeat([]byte{'P'}, 8192)))
					upper, err := sparse.NewSource(bytes.NewReader(bytes.Repeat([]byte{'U'}, int(state.size))), uint64(state.size), []sparse.Extent{{Offset: 4096, Size: 4096}})
					requireDiskIO(t, err)
					disk := config.PortableDiskConfig{Name: "data", PureBlock: true, PortableRootConfig: config.PortableRootConfig{Base: parent}}
					if state.bound {
						size := fmt.Sprintf("%d", state.size)
						disk.Slot = &config.DiskSlotConfig{Size: &size}
						disk.Binding = &config.SlotBinding{ID: "bound-medium", SourceID: "saved-parent", SizeBytes: state.size}
					}
					result, err := st.CaptureDisk(t.Context(), DiskCaptureSource{Upper: upper, Directory: input, Disk: disk}, LocalCaptureTarget{Directory: output, Mode: mode})
					requireDiskIO(t, err)
					if result.Disk.Size == nil || *result.Disk.Size != state.size {
						t.Fatalf("captured capacity = %v; want %d", result.Disk.Size, state.size)
					}
					if state.bound && (disk.Unbound() || disk.Binding.SizeBytes != state.size) {
						t.Fatal("capture changed the caller's binding")
					}
					if len(result.Disk.BaseFromRefs) != 1 {
						t.Fatalf("parent count = %d", len(result.Disk.BaseFromRefs))
					}
					requireDiskIO(t, os.RemoveAll(input))
					p := modePublisher(t, st, output, "", mode)
					top, _ := modeOpen(t, p, output, result.Disk.Base, mode)
					requireDiskIO(t, top.Close())
					lower, _ := modeOpen(t, p, output, result.Disk.BaseFromRefs[0], parentMode)
					requireDiskIO(t, lower.Close())
					want := bytes.Repeat([]byte{'U'}, int(state.size))
					copy(want[4096:8192], bytes.Repeat([]byte{'P'}, 4096))
					if got := readExportedDisk(t, st, result.Disk, output); !bytes.Equal(got, want) {
						t.Fatal("captured bytes or layer order changed")
					}
				})
			}
		}
	}
}

func TestCaptureDiskRejectsInvalidSlotBinding(t *testing.T) {
	for _, tc := range []struct {
		name    string
		binding *config.SlotBinding
		want    string
	}{
		{"unbound", nil, ErrDiskUnbound.Error()},
		{"capacity-mismatch", &config.SlotBinding{ID: "medium", SourceID: "parent", SizeBytes: 12288}, "capture disk capacity differs from binding"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := modeStorage(t)
			output := filepath.Join(t.TempDir(), "output")
			disk := config.PortableDiskConfig{Name: "data", PureBlock: true, Slot: &config.DiskSlotConfig{}, Binding: tc.binding}
			_, err := st.CaptureDisk(t.Context(), DiskCaptureSource{Upper: publishSource(t, bytes.Repeat([]byte{'U'}, 8192)), Disk: disk}, LocalCaptureTarget{Directory: output, Mode: "local"})
			if err == nil || err.Error() != tc.want {
				t.Fatalf("capture error = %v; want %s", err, tc.want)
			}
			if _, err := os.Stat(output); !os.IsNotExist(err) {
				t.Fatalf("invalid binding created output: %v", err)
			}
		})
	}
}

func TestEndedExportInheritsParentCarrier(t *testing.T) {
	for _, parentMode := range []string{"local", "bundle"} {
		for _, mode := range []string{"local", "bundle"} {
			t.Run(fmt.Sprintf("parent-%s/mode-%s", parentMode, mode), func(t *testing.T) {
				st := modeStorage(t)
				input, output := t.TempDir(), t.TempDir()
				raw := modeSource(t, st, input, parentMode, RoleOverlay, publishSource(t, bytes.Repeat([]byte{'P'}, 8192)))
				parent, err := manifest.ParseRef(raw)
				requireDiskIO(t, err)
				f := newDiffCheckpointFixture(t, parent.String())
				carrier, err := os.ReadFile(filepath.Join(input, parent.Path))
				requireDiskIO(t, err)
				requireDiskIO(t, os.WriteFile(filepath.Join(f.dir, parent.Path), carrier, 0600))
				run := CurrentRun{SandboxID: "fixture", InstanceID: "instance-mode", RunID: "run-mode"}
				disks := make([]CurrentDisk, len(f.stores))
				for i, store := range f.stores {
					info := store.Info()
					name := ""
					if i > 0 {
						name = f.cfg.Boot.Disks[i-1].Name
					}
					disks[i] = CurrentDisk{Name: name, DiffID: info.DiffID, BaseID: info.BaseID, Capacity: info.LogicalSize}
				}
				requireDiskIO(t, st.RetainCurrentDisks(t.Context(), f.owner, run, f.cfg, disks, nil))
				for _, store := range f.stores {
					requireDiskIO(t, store.Close())
				}
				requireDiskIO(t, f.owner.Close())
				result, err := st.ExportEnded(t.Context(), EndedCaptureRequest{Directory: f.dir, RunID: run.RunID, Target: LocalCaptureTarget{Directory: output, Mode: mode}})
				requireDiskIO(t, err)
				p := modePublisher(t, st, output, "", mode)
				opened, _ := modeOpen(t, p, output, result.Sandbox.SandboxRef, mode)
				root, err := sandboxfile.Open(t.Context(), opened)
				requireDiskIO(t, err)
				if len(root.Portable.Boot.Root.BaseFromRefs) != 1 {
					t.Fatalf("parent count %d", len(root.Portable.Boot.Root.BaseFromRefs))
				}
				lower := root.Portable.Boot.Root.BaseFromRefs[0]
				requireDiskIO(t, root.Close())
				requireDiskIO(t, os.Remove(filepath.Join(f.dir, parent.Path)))
				requireDiskIO(t, os.RemoveAll(input))
				opened, _ = modeOpen(t, p, output, lower, parentMode)
				data := make([]byte, 8192)
				_, err = opened.ReadAt(t.Context(), data, 0)
				requireDiskIO(t, err)
				requireDiskIO(t, opened.Close())
				if !bytes.Equal(data, bytes.Repeat([]byte{'P'}, 8192)) {
					t.Fatal("parent bytes changed")
				}
			})
		}
	}
}

// Local live capture hashes while writing its original receiver. It must not
// add a complete source identity pass inside the frozen capture window.
func TestCaptureDiskLocalReadsNewUpperOnce(t *testing.T) {
	body := bytes.Repeat([]byte{'U'}, 8192)
	reader := &countedCaptureUpper{Reader: bytes.NewReader(body)}
	upper, err := sparse.NewSource(reader, uint64(len(body)), nil)
	requireDiskIO(t, err)
	storage := modeStorage(t)
	out := t.TempDir()
	result, err := storage.CaptureDisk(t.Context(), DiskCaptureSource{Upper: upper,
		Disk: config.PortableDiskConfig{Name: "data", PureBlock: true}},
		LocalCaptureTarget{Directory: out, Mode: "local"})
	requireDiskIO(t, err)
	if reader.readBytes != len(body) {
		t.Fatalf("local capture read %d source bytes for %d payload bytes", reader.readBytes, len(body))
	}
	if got := readExportedDisk(t, storage, result.Disk, out); !bytes.Equal(got, body) {
		t.Fatal("local capture changed payload")
	}
}

type countedCaptureUpper struct {
	*bytes.Reader
	readBytes int
}

func (s *countedCaptureUpper) ReadAt(dst []byte, off int64) (int, error) {
	n, err := s.Reader.ReadAt(dst, off)
	s.readBytes += n
	return n, err
}
