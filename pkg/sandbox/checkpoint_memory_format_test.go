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
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

// Exercise the real memfd/socket handoff, selected encoder and existing reader.
// No VMM is needed to verify that encoding does not change the frozen layer or
// require a final payload before the initial checkpoint is readable.
func TestCheckpointMemorySaveFormats(t *testing.T) {
	for _, tc := range []struct {
		name, mode                    string
		encrypted, required, noConfig bool
	}{
		{name: "default"},
		{name: "local", mode: ctl.SnapshotModeLocal},
		{name: "bundle", mode: ctl.SnapshotModeBundle},
		{name: "local-sdk-required-manifest-off", mode: ctl.SnapshotModeLocal, encrypted: true, required: true},
		{name: "local-sdk-required-no-manifest", mode: ctl.SnapshotModeLocal, encrypted: true, required: true, noConfig: true},
		{name: "local-sdk-auto-manifest-off", mode: ctl.SnapshotModeLocal, encrypted: true},
		{name: "bundle-sdk-required-manifest-off", mode: ctl.SnapshotModeBundle, encrypted: true, required: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mode := tc.mode
			binary := checkpointHandoffBinary(t, mode)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			directory := t.TempDir()
			runDir := filepath.Join(t.TempDir(), "run")
			if err := os.Mkdir(runDir, 0700); err != nil {
				t.Fatal(err)
			}
			m, err := memory.Create("format-capture", 3*4096)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			copy(m.Bytes(), bytes.Repeat([]byte{0x63}, 3*4096))
			cfg := &manifest.Config{Chunker: chunker.Config{Mode: "fixed", Fixed: chunker.FixedConfig{Size: "4KiB"}}, Crypto: manifestcrypto.Config{Chunk: "aes", Manifest: "aes"}}
			if tc.noConfig {
				cfg = nil
			}
			key := [32]byte{0x31, 0x72}
			resolverClosed := false
			opts := RunOptions{EnableCheckpoint: true, CheckpointMode: mode, runtime: &Runtime{spec: RuntimeSpec{HolderExecutable: binary}}, SandboxID: "sid", checkpointDir: directory, ManifestCfg: cfg, memoryLogf: t.Logf,
				CustomerKeyFn: func() ([32]byte, error) {
					if resolverClosed {
						return [32]byte{}, errors.New("borrowed resolver closed")
					}
					return key, nil
				},
			}
			if tc.encrypted {
				opts.LocalCodec, err = manifestcrypto.NewTarStreamCodec(key)
				if err != nil {
					t.Fatal(err)
				}
				opts.LocalRequired = tc.required
			}
			save, err := prepareCheckpointMemorySave(ctx, ctl.Request{CheckpointID: "first"}, opts, m, runDir)
			if err != nil || save == nil {
				t.Fatalf("prepare: %v %v", save, err)
			}
			defer save.abort()
			sink := snapshot.NewFileSink(opts.checkpointDir, opts.SandboxID, opts.LocalCodec, opts.LocalRequired, opts.memoryLogf)
			defer sink.Close()
			cfgBytes, err := snapshot.MarshalConfig(&snapshot.Config{Version: 1, SandboxRef: "manifest://" + strings.Repeat("a", 64)})
			if err != nil {
				t.Fatal(err)
			}
			capture := save.capture(opts, nil, false)
			view := &memory.CaptureView{Size: 3 * 4096, Materialized: []byte{1}, Dirty: []byte{1}, Released: []byte{2}}
			source, _, err := capture.Build(ctx, sink, []byte("{}"), []byte("{}"), cfgBytes, view)
			if err != nil {
				t.Fatal(err)
			}
			rootRef, rootPath, err := sink.AbsorbSnapshot(ctx, source)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := os.Lstat(filepath.Join(directory, "sid.snapshot")); !os.IsNotExist(err) {
				t.Fatalf("uncommitted alias: %v", err)
			}
			open := func(ctx context.Context, raw string) (fetch.Stream, error) {
				ref, err := manifest.ParseRef(raw)
				if err != nil {
					return nil, err
				}
				return artifact.OpenFile(ctx, filepath.Join(directory, ref.Path), ref, cfg, func() ([32]byte, error) { return key, nil }, nil, opts.LocalCodec, opts.LocalRequired)
			}
			want := "@digest:"
			if tc.encrypted {
				want = "@hmac:"
			}
			if strings.Contains(rootRef, "@manifest:") || !strings.Contains(rootRef, want) {
				t.Fatalf("checkpoint S must use local: %s", rootRef)
			}
			// Read with the configured local encryption policy through the normal loader.
			root, err := open(ctx, rootRef)
			if err != nil {
				t.Fatal(err)
			}
			metadata, err := snapshotfile.ReadMetadata(ctx, root)
			if err != nil {
				t.Fatal(err)
			}
			if err := root.Close(); err != nil {
				t.Fatal(err)
			}
			if metadata.LocalCheckpoint == nil {
				t.Fatal("missing local descriptor")
			}
			if err := capture.Commit(&snapshot.Outputs{SnapshotRef: rootRef, SandboxRef: "manifest://" + strings.Repeat("a", 64)}); err != nil {
				t.Fatal(err)
			}
			if err := sink.CommitSnapshot(ctx, rootRef, rootPath); err != nil {
				t.Fatal(err)
			}
			storage, err := artifact.NewProcessStorageWithLocalAccess(cfg, func() ([32]byte, error) { return key, nil }, opts.LocalCodec, opts.LocalRequired)
			if err != nil {
				t.Fatal(err)
			}
			defer storage.Close()
			readerOptions := memorycheckpoint.OpenOptions{Directory: directory, OpenFile: open, Local: storage.MemoryCheckpointLocal(directory, *metadata.LocalCheckpoint)}
			backing, err := memorycheckpoint.OpenObject(ctx, *metadata.LocalCheckpoint, readerOptions)
			if err != nil {
				t.Fatal(err)
			}
			defer backing.Close()
			check := func() {
				t.Helper()
				top, _, err := snapshot.CaptureMemory(backing.Reader, backing.Map, false)
				if err != nil {
					t.Fatal(err)
				}
				for page, want := range []sparse.RunKind{sparse.Data, sparse.Zero, sparse.Hole} {
					run, err := top.RunAt(uint64(page*4096), 4096)
					if err != nil || run.Kind() != want {
						t.Fatalf("page %d: %v %v", page, run, err)
					}
				}
				b := make([]byte, 4096)
				if _, err := top.ReadAt(ctx, b, 0); err != nil || !bytes.Equal(b, bytes.Repeat([]byte{0x63}, 4096)) {
					t.Fatalf("frozen data changed: %v", err)
				}
			}
			check()

			resolverClosed = true
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-save.process.Done():
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err := save.process.ExitError(); err != nil {
				t.Fatal(err)
			}
			check()
			_, r, err := memorycheckpoint.ReadObject(directory, save.memoryID)
			if err != nil || !r.Complete {
				t.Fatalf("unfinished object: %+v %v", r, err)
			}
			version, err := memorycheckpoint.ReadVersion(r)
			if err != nil || version == nil {
				t.Fatalf("missing named memory version: %v", err)
			}
			info, err := diffstore.Probe(filepath.Join(directory, version.Output().Path))
			if err != nil || info.Encrypted != tc.encrypted {
				t.Fatalf("wrong memory encryption: %+v %v", info, err)
			}
			if tc.encrypted {
				_, err := version.Open(ctx, directory, nil, false)
				if !errors.Is(err, diffstore.ErrEncryptionRequired) {
					t.Fatalf("plaintext reader accepted encrypted memory: %v", err)
				}
			}
			fresh, err := memorycheckpoint.OpenObject(ctx, *metadata.LocalCheckpoint, readerOptions)
			if err != nil {
				t.Fatal(err)
			}
			defer fresh.Close()
			var b [1]byte
			if _, err := fresh.Reader.ReadAt(b[:], 0); err != nil || b[0] != 0x63 {
				t.Fatalf("reopen completed file: %v", err)
			}
		})
	}
}

func TestCheckpointMemoryRejectsUnsupportedRetentionBeforeCapture(t *testing.T) {
	for _, tc := range []struct {
		name   string
		adjust func(*SnapshotHandler, *ctl.Request)
		want   string
	}{
		{"resume-after", func(_ *SnapshotHandler, r *ctl.Request) { r.ResumeAfter = true }, "does not support resume"},
		{"checkpoint-disabled", func(h *SnapshotHandler, _ *ctl.Request) { h.EnableCheckpoint = false }, "holder capability"},
		{"no-runtime-owner", func(h *SnapshotHandler, _ *ctl.Request) { h.runtime = nil }, "holder capability"},
		{"managed-without-permit", func(h *SnapshotHandler, _ *ctl.Request) {
			h.CurrentRun = &artifact.CurrentRun{SandboxID: "sid", InstanceID: "instance", RunID: "run"}
		}, "retirement permit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			directory := t.TempDir()
			h := &SnapshotHandler{EnableCheckpoint: true, CheckpointMode: ctl.SnapshotModeBundle, CheckpointDir: directory, runtime: &Runtime{}, CHProcess: func() processSignaler { t.Error("rejected request reached runtime"); return nil }}
			req := ctl.Request{Type: ctl.TypeCheckpointSnapshotRequest, CheckpointID: "next", NoWaitForPreviousMemorySave: true}
			tc.adjust(h, &req)
			if _, err := h.handleContext(context.Background(), req, "", nil); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err=%v want %s", err, tc.want)
			}
		})
	}
}

// A custom in-process codec and a different customer key cannot cross the
// executable boundary. Reject both before touching a memfd or publishing state.
type unsupportedHolderCodec struct{ tarstream.Codec }

func TestCheckpointMemoryRejectsUnlaunchableCodecBeforeCapture(t *testing.T) {
	key := [32]byte{1}
	standard, _ := manifestcrypto.NewTarStreamCodec(key)
	wrong, _ := manifestcrypto.NewTarStreamCodec([32]byte{2})
	for _, tc := range []struct {
		name  string
		codec tarstream.Codec
		want  string
	}{
		{"custom", unsupportedHolderCodec{standard}, "cannot be reconstructed"},
		{"wrong-key", wrong, "does not match"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			directory := t.TempDir()
			opts := RunOptions{EnableCheckpoint: true, CheckpointMode: ctl.SnapshotModeLocal, runtime: &Runtime{spec: RuntimeSpec{HolderExecutable: testHolderBinary}}, SandboxID: "sid", checkpointDir: directory, LocalCodec: tc.codec, LocalRequired: true, CustomerKeyFn: func() ([32]byte, error) { return key, nil }}
			save, err := prepareCheckpointMemorySave(context.Background(), ctl.Request{CheckpointID: "rejected"}, opts, nil, "")
			if save != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("invalid holder codec reached capture: %v %v", save, err)
			}
			entries, err := os.ReadDir(directory)
			if err != nil || len(entries) != 0 {
				t.Fatalf("rejected capture published state: %v %v", entries, err)
			}
		})
	}
}
