package sandbox

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/chunker"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/internal/gvisorstate"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"golang.org/x/sys/unix"
)

func TestCheckpointGroupIndependentHolder(t *testing.T) {
	for _, mode := range []string{ctl.SnapshotModeLocal, ctl.SnapshotModeBundle} {
		for _, withMemory := range []bool{false, true} {
			name := mode + "/disk"
			if withMemory {
				name = mode + "/memory"
			}
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				dir := t.TempDir()
				owner, err := diffstore.LockDirectory(dir)
				if err != nil {
					t.Fatal(err)
				}
				defer owner.Close()
				cfg := &manifest.Config{Chunker: chunker.Config{Mode: "fixed", Fixed: chunker.FixedConfig{Size: "4KiB"}}, Crypto: manifestcrypto.Config{Chunk: "aes", Manifest: "aes"}}
				key := [32]byte{0x37}
				codec, err := manifestcrypto.NewTarStreamCodec(key)
				if err != nil {
					t.Fatal(err)
				}
				storage, err := artifact.NewProcessStorageWithLocalAccess(cfg, func() ([32]byte, error) { return key, nil }, codec, true)
				if err != nil {
					t.Fatal(err)
				}
				defer storage.Close()
				portable, err := snapshotTestLivePortable(t).Checkpointed("")
				if err != nil {
					t.Fatal(err)
				}
				path := filepath.Join(dir, "diffs", "root.diff")
				cow, err := diffstore.OpenDisk(path, nil, diffstore.DiffInit{CreateSize: 3 * 4096}, diffstore.WithCheckpoint("root", artifact.DiffCheckpointBaseID(portable.Boot.Root)), diffstore.WithDiffEncryption(key, true))
				if err != nil {
					t.Fatal(err)
				}
				defer cow.Close()
				if err = cow.WaitMaterialized(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err = cow.WriteAt(bytes.Repeat([]byte{0x41}, 4096), 0); err != nil {
					t.Fatal(err)
				}
				if err = cow.Discard(4096, 4096); err != nil {
					t.Fatal(err)
				}
				runtime := restoredCheckpointRuntime(t, mode)
				runtime.checkpointOwner = owner
				opts := RunOptions{EnableCheckpoint: true, CheckpointMode: mode, SandboxID: "sid", checkpointDir: dir, checkpointStorage: storage, runtime: runtime, PortableConfig: portable,
					ManifestCfg: cfg, CustomerKeyFn: func() ([32]byte, error) { return key, nil }, LocalCodec: codec, LocalRequired: true, memoryLogf: t.Logf}
				req := ctl.Request{CheckpointID: "C1"}
				var save *checkpointMemorySave
				if withMemory {
					m, err := memory.Create("group-memory", 3*4096)
					if err != nil {
						t.Fatal(err)
					}
					defer m.Close()
					copy(m.Bytes(), bytes.Repeat([]byte{0x61}, 3*4096))
					save, err = prepareCheckpointMemorySave(ctx, req, opts, m, t.TempDir())
					if err != nil {
						t.Fatal(err)
					}
				}
				refs := bindCheckpointDisks([]SnapDiskRef{{Size: cow.Size(), SnapshotView: cow.SnapshotView}}, []DiskBackend{{Cow: cow}})
				save, err = prepareCheckpointGroup(ctx, req, opts, refs, save)
				if err != nil {
					t.Fatal(err)
				}
				defer save.abort()
				fc := save.frozenCheckpoint(opts)
				cp := &sandboxfile.Checkpoint{Version: 3, CheckpointID: "C1", Generation: sandboxfile.NewFrozenGeneration(), Holder: save.group.manifest.ID, Root: sandboxfile.CheckpointDisk{DiffID: "root"}}
				if err = fc.Freeze(ctx, cp, []snapshot.DiskDiff{{DiffID: "root", FreezeCheckpoint: cow.FreezeCheckpoint}}); err != nil {
					t.Fatal(err)
				}
				defer save.group.releaseProducer()
				sink := snapshot.NewFileSink(opts.checkpointDir, opts.SandboxID, opts.LocalCodec, opts.LocalRequired, opts.memoryLogf)
				defer sink.Close()
				source, err := sandboxfile.BuildCheckpointSource(ctx, portable, cp)
				if err != nil {
					t.Fatal(err)
				}
				eref, epath, err := sink.AbsorbSandbox(ctx, source)
				if err != nil {
					t.Fatal(err)
				}
				out := &snapshot.Outputs{SandboxRef: eref, SandboxPath: epath}
				if withMemory {
					cfgBytes, err := snapshot.MarshalConfig(&snapshot.Config{Version: 1, SandboxRef: eref})
					if err != nil {
						t.Fatal(err)
					}
					top, _, err := save.capture(opts, nil, false).Build(ctx, sink, []byte("{}"), []byte("{}"), cfgBytes, &memory.CaptureView{Size: 3 * 4096, Materialized: []byte{1}, Dirty: []byte{1}, Released: []byte{2}})
					if err != nil {
						t.Fatal(err)
					}
					out.SnapshotRef, out.SnapshotPath, err = sink.AbsorbSnapshot(ctx, top)
					if err != nil {
						t.Fatal(err)
					}
				}
				if err = fc.Commit(out); err != nil {
					t.Fatal(err)
				}
				if err = save.group.releaseProducer(); err != nil {
					t.Fatal(err)
				}
				if err = save.retire(); err != nil {
					t.Fatal(err)
				}
				owner.Close()
				pins, err := storage.PinDiffCheckpoints(ctx, dir, cp)
				if err != nil {
					t.Fatal(err)
				}
				defer pins.Close()
				var value [1]byte
				if _, err = pins.Root.ReadAt(ctx, value[:], 0); err != nil || value[0] != 0x41 {
					t.Fatal("independent disk read", err, value)
				}
				select {
				case <-save.process.Done():
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if err = save.process.ExitError(); err != nil {
					t.Fatal(err)
				}
				record, err := artifact.ReadCheckpointCapture(ctx, dir, artifact.CurrentRun{SandboxID: "sid"}, "C1")
				if err != nil || record == nil || record.GroupID != cp.Holder || !record.FileReady || !record.RuntimeRetired || (record.MemoryID != "") != withMemory {
					t.Fatal("group retirement evidence", record, err)
				}
				next, err := diffstore.LockDirectory(dir)
				if err != nil {
					t.Fatal("child retained directory", err)
				}
				defer next.Close()
			})
		}
	}
}

// Force a manifest rejection while the Sentry can still resume. A zero
// Capture rejects any attempt to seal, making a premature handoff observable.
func TestSentryGeometrySealFollowsGroupCommit(t *testing.T) {
	fd, err := unix.MemfdCreate("sentry-group", unix.MFD_ALLOW_SEALING|unix.MFD_CLOEXEC)
	if err != nil {
		t.Fatal(err)
	}
	live := os.NewFile(uintptr(fd), "sentry-group")
	defer live.Close()
	if err := live.Truncate(4096); err != nil {
		t.Fatal(err)
	}
	ro, err := memorycheckpoint.ReadOnlyMemfd(fd)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	id, err := resource.NewClientID()
	if err != nil {
		t.Fatal(err)
	}
	owner, err := resource.IdentifyProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	capture := memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: "sandbox"}}
	save := &checkpointMemorySave{
		// Let the holder create its private directory. Under umask 0002,
		// testing.TempDir itself can be group-writable and fail the readback.
		directory: filepath.Join(t.TempDir(), "checkpoint"), file: ro, captureIdentity: capture, sentryCapture: &gvisorstate.Capture{},
		descriptor: memorycheckpoint.Descriptor{Version: memorycheckpoint.Version, MemoryID: "mem", CheckpointID: "cp", Size: 4096, MapRef: "file://capture.map@digest:" + strings.Repeat("a", 64)},
		group: &frozenCheckpointGroup{manifest: checkpoint.Manifest{
			Version: 1, ID: id, CheckpointID: "cp", Generation: sandboxfile.NewFrozenGeneration(),
			DirectoryIdentity: "directory", Producer: owner, Capture: capture,
		}},
	}
	// The missing disk rejects the group only after the memory proposal.
	err = save.frozenCheckpoint(RunOptions{}).Commit(&snapshot.Outputs{SnapshotRef: "S", SandboxRef: "E"})
	if !errors.Is(err, holder.ErrConflict) || save.committed.Load() || save.group.manifest.Memory == nil {
		t.Fatalf("expected rejected memory proposal, got %v", err)
	}
	if _, _, err := checkpoint.Read(save.directory, id); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected decision after rejected proposal: %v", err)
	}
	if err := live.Truncate(8192); err != nil {
		t.Fatal(err)
	}
	if err := live.Truncate(4096); err != nil {
		t.Fatal(err)
	}

	// A successful decision must still refuse to pass FDs if sealing fails.
	save.group.manifest.Disks = []checkpoint.Disk{{
		ID: checkpoint.DiskID(id, "root"), Name: "root", Role: "overlay", Generation: 1,
		Info: diffstore.Info{DiffID: "root", BaseID: "base", LogicalSize: 4096}, Data: checkpoint.FileIdentity{Inode: 1},
	}}
	if _, files, err := save.holderInputs(nil); err == nil || len(files) != 0 {
		t.Fatalf("unsealed handoff returned %d files, err=%v", len(files), err)
	}
	if _, _, err := checkpoint.Read(save.directory, id); err != nil {
		t.Fatalf("missing group decision: %v", err)
	}
	if _, _, err := memorycheckpoint.ReadObject(save.directory, "mem"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("premature memory projection: %v", err)
	}
}
