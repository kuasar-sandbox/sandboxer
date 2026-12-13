package sandbox

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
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
				receiverStorage, err := artifact.NewProcessStorageWithLocalAccess(manifestCfg, keyFn, nil, false, opts.Fetcher)
				if err != nil {
					t.Fatal(err)
				}
				defer receiverStorage.Close()
				receiver, err := receiverStorage.NewLocalDiskCapture(ctx, artifact.LocalCaptureTarget{Directory: outDir, Mode: mode})
				if err != nil {
					t.Fatal(err)
				}
				defer receiver.Close()
				capture, _, err := prepareSelectedCapture(ctx, ctl.Request{DiskName: "data", OutDir: outDir, Mode: mode}, opts, disks, receiver)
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

func TestSelectedCheckpointRollsBackOnlyBeforeRootSubmission(t *testing.T) {
	for _, stage := range []string{"descriptor validation", "root submission", "success", "after takeover", "closed owner"} {
		t.Run(stage, func(t *testing.T) {
			dir := t.TempDir()
			owner, err := diffstore.LockDirectory(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer owner.Close()
			req := ctl.Request{DiskName: "data", CheckpointID: "choice", OutDir: dir}
			disk := config.PortableDiskConfig{Name: "data", PureBlock: true}
			cfg := &config.PortableSandboxConfig{Boot: config.PortableBootConfig{Disks: []config.PortableDiskConfig{disk}}}
			opts := RunOptions{SandboxID: "unit", PortableConfig: cfg, Cfg: &config.SandboxConfig{Boot: config.BootConfig{Disks: []config.DiskConfig{{Name: "data"}}}}, runtime: &Runtime{checkpointOwner: owner}}
			pinned := false
			d := SnapDiskRef{Size: 4096, DiffID: "data", Export: func(context.Context) (snapshot.ExportView, error) {
				t.Fatal("checkpoint exported active view")
				return nil, nil
			},
				Checkpoint: func(context.Context, string) error { pinned = true; return nil }, WaitMaterialized: func(context.Context) error { return nil }, DeleteCheckpoint: func(context.Context, string) error { pinned = false; return nil }}
			switch stage {
			case "closed owner":
				owner.Close()
			case "after takeover":
				opts.runtime.checkpointOwner = nil
				opts.runtime.spec.checkpointPlan = &CheckpointDiskPlan{Follower: &CheckpointFollower{owner: owner}}
			case "descriptor validation":
				opts.CurrentRun = &artifact.CurrentRun{SandboxID: "other", InstanceID: "instance", RunID: "run"}
			case "root submission":
				path, err := artifact.WriteDiskCheckpoint(owner, nil, "unit", req.CheckpointID, "data", 4096, disk, nil)
				if err != nil {
					t.Fatal(err)
				}
				if err = os.WriteFile(path, []byte("foreign"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			capture, _, err := prepareSelectedCapture(t.Context(), req, opts, []SnapDiskRef{{}, d}, nil)
			if err != nil {
				t.Fatal(err)
			}
			out, err := capture(t.Context())
			switch stage {
			case "descriptor validation", "closed owner":
				if err == nil || errors.Is(err, snapshot.ErrCaptureCommitted) || pinned || out != nil {
					t.Fatalf("pre-submit outcome=%+v, err=%v, pinned=%v", out, err, pinned)
				}
				if err := artifact.CheckDiskCheckpointIDAvailable(dir, req.CheckpointID); err != nil {
					t.Fatal(err)
				}
			case "root submission":
				if !errors.Is(err, snapshot.ErrCaptureCommitted) || !pinned || out == nil || !out.Committed {
					t.Fatalf("post-submit outcome=%+v, err=%v, pinned=%v", out, err, pinned)
				}
				data, e := os.ReadFile(out.DiskCheckpointPath)
				if e != nil || string(data) != "foreign" {
					t.Fatalf("replaced descriptor: %q, %v", data, e)
				}
			case "success", "after takeover":
				if err != nil || !pinned || out == nil || !out.Committed {
					t.Fatalf("committed outcome=%+v, err=%v, pinned=%v", out, err, pinned)
				}
				cp, e := artifact.ReadDiskCheckpoint(out.DiskCheckpointPath)
				if e != nil || cp.CheckpointID != req.CheckpointID {
					t.Fatalf("checkpoint=%+v err=%v", cp, e)
				}
			}
		})
	}
}

func TestSingleDiskExportRejectsBundleKeyBeforeOutputOrFreeze(t *testing.T) {
	dir := t.TempDir()
	portable := snapshotTestPortable(t)
	portable.Version = 2
	portable.Mounts = []config.MountConfig{{Type: "disk", Source: "data", Target: "/data"}}
	portable.Boot.Root = config.PortableRootConfig{Base: "self"}
	portable.Boot.Disks = []config.PortableDiskConfig{{Name: "data", PureBlock: true}}
	injected := errors.New("key unavailable")
	opts := RunOptions{SandboxID: "unit", Cfg: &config.SandboxConfig{Boot: config.BootConfig{Disks: []config.DiskConfig{{Name: "data"}}}}, PortableConfig: portable, ManifestCfg: runFromManifestConfig([32]byte{7}, ""), CustomerKeyFn: func() ([32]byte, error) { return [32]byte{}, injected }}
	disks := []SnapDiskRef{{}, {Size: 4096, SnapshotView: func() (io.ReadSeeker, []sparse.Extent, error) { t.Fatal("disk frozen"); return nil, nil, nil }, Export: func(context.Context) (snapshot.ExportView, error) { t.Fatal("active view opened"); return nil, nil }}}
	out := filepath.Join(dir, "out")
	_, err := handleExportRequest(t.Context(), ctl.Request{Mode: ctl.SnapshotModeBundle, DiskName: "data", OutDir: out}, opts, disks, nil, filepath.Join(dir, "unused.sock"), dir, "", nil, nil, nil, nil, func() error { t.Fatal("VM entered capture recovery"); return nil }, nil, discardLogf)
	if !errors.Is(err, injected) {
		t.Fatalf("bundle key preflight = %v", err)
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatalf("preflight created output: %v", err)
	}
}
