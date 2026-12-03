package sandbox

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

func TestSelectedCaptureUsesActualLocalDiskSources(t *testing.T) {
	for _, mode := range []string{ctl.SnapshotModeLocal, ctl.SnapshotModeBundle} {
		for _, restored := range []bool{false, true} {
			name := mode + "/cold"
			if restored {
				name = mode + "/restored"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				lowerDir := t.TempDir()
				sink := snapshot.NewFileSink(lowerDir, "lower", nil, false, nil)
				defer sink.Close()
				var logical, actual []string
				for _, b := range []byte{'A', 'Z'} {
					ref, path, err := sink.AbsorbOverlay(ctx, bytes.NewReader(bytes.Repeat([]byte{b}, 8192)), nil)
					if err != nil {
						t.Fatal(err)
					}
					logical = append(logical, ref)
					r, err := manifest.ParseBaseRef(ref)
					if err != nil {
						t.Fatal(err)
					}
					r.Path = path
					actual = append(actual, r.String())
				}
				portable := &config.PortableSandboxConfig{Boot: config.PortableBootConfig{Disks: []config.PortableDiskConfig{
					{Name: "data", PureBlock: true, PortableRootConfig: config.PortableRootConfig{Base: logical[0], BaseFromRefs: logical[1:]}},
				}}}
				host := &config.SandboxConfig{Boot: config.BootConfig{Disks: []config.DiskConfig{
					{Name: "data", PureBlock: true, RootConfig: config.RootConfig{Base: actual[0], BaseFromRefs: actual[1:]}},
				}}}
				keyFn := func() ([32]byte, error) { return [32]byte{7}, nil }
				manifestCfg := runFromManifestConfig([32]byte{7}, "")
				opts := RunOptions{Cfg: host, PortableConfig: portable, ManifestCfg: manifestCfg, CustomerKeyFn: keyFn, Fetcher: &checkpointNoFetch{t: t}}
				if restored {
					opts.SourceBinding = &RunSourceBinding{RelativeDir: t.TempDir()}
				}
				cow, err := diffstore.OpenDisk(filepath.Join(t.TempDir(), "active.diff"), nil, diffstore.DiffInit{CreateSize: 8192})
				if err != nil {
					t.Fatal(err)
				}
				defer cow.Close()
				if _, err := cow.WriteAt(bytes.Repeat([]byte{'B'}, 4096), 0); err != nil {
					t.Fatal(err)
				}
				disks := bindCheckpointDisks([]SnapDiskRef{{}, {Size: 8192}}, []DiskBackend{{}, {Cow: cow}})
				outDir := t.TempDir()
				capture, _, err := prepareSelectedCapture(ctx, ctl.Request{DiskName: "data", OutDir: outDir, Mode: mode}, opts, disks)
				if err != nil {
					t.Fatal(err)
				}
				out, err := capture(ctx)
				if err != nil {
					t.Fatal(err)
				}
				raw, err := os.ReadFile(out.DiskPath)
				if err != nil {
					t.Fatal(err)
				}
				if bytes.Contains(raw, []byte(lowerDir)) {
					t.Fatal("capture exposed an absolute host source path")
				}
				// The output owns its immutable copies. Removing the original lowers
				// and continuing writes to the live upper cannot change this capture.
				for _, raw := range actual {
					ref, err := manifest.ParseBaseRef(raw)
					if err != nil {
						t.Fatal(err)
					}
					if err := os.Remove(ref.Path); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := cow.WriteAt(bytes.Repeat([]byte{'C'}, 4096), 0); err != nil {
					t.Fatal(err)
				}
				var disk config.DiskV1
				disk, err = config.ParseCapturedDisk(raw, outDir)
				if err != nil {
					t.Fatal(err)
				}
				storage, err := artifact.NewProcessStorageWithCustomerKey(manifestCfg, keyFn)
				if err != nil {
					t.Fatal(err)
				}
				defer storage.Close()
				refs := append([]string{disk.Base}, disk.BaseFromRefs...)
				if len(refs) != 3 {
					t.Fatalf("captured layers = %v", refs)
				}
				for i, raw := range refs {
					ref, err := manifest.ParseBaseRef(raw)
					if err != nil {
						t.Fatal(err)
					}
					file, err := storage.OpenFile(ctx, ref.Path, ref)
					if err != nil {
						t.Fatal(err)
					}
					got := make([]byte, 4096)
					_, readErr := file.ReadAt(ctx, got, 0)
					closeErr := file.Close()
					if readErr != nil || closeErr != nil || !bytes.Equal(got, bytes.Repeat([]byte{[]byte{'B', 'A', 'Z'}[i]}, len(got))) {
						t.Fatalf("layer %d: read=%v close=%v first byte=%q", i, readErr, closeErr, got[:1])
					}
				}
				if portable.Boot.Disks[0].Base != logical[0] || !reflect.DeepEqual(portable.Boot.Disks[0].BaseFromRefs, logical[1:]) {
					t.Fatal("capture rewrote the borrowed portable graph")
				}
			})
		}
	}
}
