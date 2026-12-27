package sandbox

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/diskpolicy"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

type guardedDisk struct {
	sparse.Source
	t *testing.T
}

func (s *guardedDisk) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if off < s.Size()-22 {
		s.t.Fatalf("host attempted a disk read at offset %d", off)
	}
	return s.Source.ReadAt(ctx, b, off)
}

func (*guardedDisk) Close() error { return nil }

func TestOpaqueDiskPreflight(t *testing.T) {
	ctx := diskpolicy.WithOpaque(t.Context())
	open := func(context.Context, string, manifest.Ref) (fetch.Stream, error) {
		data := make([]byte, 4096)
		src, err := sparse.NewSource(bytes.NewReader(data), uint64(len(data)), nil)
		if err != nil {
			return nil, err
		}
		return &guardedDisk{src, t}, nil
	}
	cfg := &config.SandboxConfig{}
	cfg.Boot.Root = config.RootConfig{Base: "file:///root.image", Overlay: &config.OverlayConfig{Base: "file:///upper.overlay"}}
	cfg.Launch.Exec = "/app"
	if _, err := preflightColdArtifacts(ctx, cfg, nil, nil, t.TempDir(), "demo", nil, [32]byte{}, false, open, nil); err != nil {
		t.Fatal(err)
	}
	base, _, err := OpenBlockReaderWithOpener(ctx, cfg.Boot.Root.Overlay.Base, nil, nil, nil, false, open)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	path := filepath.Join(t.TempDir(), "upper.diff")
	cow, err := diffstore.OpenDisk(path, base, diffstore.DiffInit{CreateSize: base.Size()})
	if err != nil {
		t.Fatal(err)
	}
	if err = validateExt4BlockReader(ctx, cow); err != nil {
		t.Fatal(err)
	}
	if err = cow.Close(); err != nil {
		t.Fatal(err)
	}
	if err = diffstore.ValidateExistingDiffExt4(ctx, path, base); err != nil {
		t.Fatal(err)
	}
	if err = diffstore.ValidateExistingDiffExt4(t.Context(), path, nil); err == nil {
		t.Fatal("legacy preflight must reject missing ext4 magic")
	}
	cfg.Boot.Disks = []config.DiskConfig{{Name: "extra", RootConfig: config.RootConfig{Base: "file:///extra.ext4"}}}
	if _, err := preflightColdArtifacts(ctx, cfg, nil, nil, t.TempDir(), "demo", nil, [32]byte{}, false, open, nil); err != nil {
		t.Fatal(err)
	}
	cfg.Boot.Disks[0].Slot = &config.DiskSlotConfig{}
	if _, err := preflightColdArtifacts(ctx, cfg, nil, nil, t.TempDir(), "demo", nil, [32]byte{}, false, open, nil); err == nil {
		t.Fatal("slot accepted")
	}
}

func TestOpaqueTemplate(t *testing.T) {
	ctx := diskpolicy.WithOpaque(t.Context())
	const ref = "mkfs://ext4?size=1MiB"
	capacity, err := TemplateCapacity(ctx, ref, nil, nil)
	if err != nil || capacity != 1<<20 {
		t.Fatalf("capacity %d: %v", capacity, err)
	}
	path := filepath.Join(t.TempDir(), "upper.diff")
	for _, fresh := range []bool{true, false} {
		init, err := PrepareDiffWithStorage(ctx, path, ref, nil, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		invoked := false
		if create := init.Template; create != nil {
			init.Template = func() (diffstore.TemplateSource, error) { invoked = true; return create() }
		}
		disk, err := diffstore.OpenDisk(path, nil, init)
		if err != nil {
			t.Fatal(err)
		}
		if err := disk.Close(); err != nil {
			t.Fatal(err)
		}
		if invoked != fresh {
			t.Fatalf("fresh=%t generator invoked=%t", fresh, invoked)
		}
	}
}

func TestOpenRunSourceForExecutor(t *testing.T) {
	ctx := t.Context()
	storage, err := artifact.NewProcessStorage(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	cfg := testRunFromPortable(t)
	cfg.Boot.Root = config.PortableRootConfig{Base: "self", Overlay: &config.PortableOverlayConfig{}}
	meta, err := config.MarshalPortableSandboxConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	payload := lifecycleEROFSFixture()
	logical, err := sandboxfile.BuildSource(sparse.Dense(bytes.NewReader(payload), uint64(len(payload))), []byte("{}"), meta)
	if err != nil {
		t.Fatal(err)
	}
	_, path, err := snapshot.NewFileSink(t.TempDir(), "demo", nil, false, nil).AbsorbSandbox(ctx, logical)
	if err != nil {
		t.Fatal(err)
	}
	if src, _, err := OpenRunSourceForExecutor(ctx, path, storage, nil, "gvisor"); err == nil || src != nil || !strings.Contains(err.Error(), "direct EROFS") {
		t.Fatalf("direct image was not rejected: %v", err)
	}
	if _, _, err := OpenRunSourceForExecutor(ctx, path, storage, nil, "unknown"); err == nil || !strings.Contains(err.Error(), "invalid executor") {
		t.Fatal(err)
	}
	src, selected, err := OpenRunSourceForExecutor(ctx, path, storage, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if selected != "kvm" {
		t.Fatalf("SDK default = %q", selected)
	}
}

func TestDeriveRuntimeSpecOpaque(t *testing.T) {
	shape, launch, fetcher := coldPreparationFixture(t)
	fetcher.body = make([]byte, 4096) // no valid EROFS magic
	cfg, err := launch.config(shape.config())
	if err != nil {
		t.Fatal(err)
	}
	opts := DeriveRuntimeOptions{Executor: "gvisor", Launch: launch}
	bound, err := DeriveRuntimeSpecWithOptions(t.Context(), cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	if bound.Executor != "gvisor" || len(bound.Disks) != 1 || bound.Disks[0].BaseCapacity != 4096 {
		t.Fatalf("selection %q disks %+v", bound.Executor, bound.Disks)
	}
	opts.Executor = ""
	if _, err := DeriveRuntimeSpecWithOptions(t.Context(), cfg, opts); err == nil {
		t.Fatal("SDK default skipped KVM image validation")
	}
}
