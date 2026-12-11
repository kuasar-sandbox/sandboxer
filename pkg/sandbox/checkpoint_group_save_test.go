package sandbox

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/chunker"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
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
				runtime := &Runtime{spec: RuntimeSpec{HolderExecutable: testHolderBinary}, checkpointOwner: owner}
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
				makeSink, err := checkpointMemorySink(ctx, opts)
				if err != nil {
					t.Fatal(err)
				}
				sink, err := makeSink()
				if err != nil {
					t.Fatal(err)
				}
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
