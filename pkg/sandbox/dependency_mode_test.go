package sandbox

import (
	"bytes"
	"fmt"
	"github.com/kuasar-sandbox/accelerator/pkg/image"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/chunker"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"os"
	"path/filepath"
	"testing"
)

func TestCaptureDependencyInheritsParentCarrier(t *testing.T) {
	for _, parentMode := range []string{"local", "bundle"} {
		for _, mode := range []string{"local", "bundle"} {
			t.Run(fmt.Sprintf("parent-%s/mode-%s", parentMode, mode), func(t *testing.T) {
				ctx := t.Context()
				input, output := t.TempDir(), t.TempDir()
				keyFn := func() ([32]byte, error) { return [32]byte{0x71, 0x72, 0x73}, nil }
				cfg := &config.ManifestConfig{Manifest: manifest.ManifestSubConfig{WriteGeneration: "G1"}, Chunker: chunker.Config{Mode: "fixed", Fixed: chunker.FixedConfig{Size: "4KiB"}}, Crypto: manifestcrypto.Config{Chunk: "aes", Manifest: "aes"}}
				source := sparse.Dense(bytes.NewReader(bytes.Repeat([]byte{'P'}, 8192)), 8192)
				var raw, path string
				var err error
				if parentMode == "bundle" {
					sink, e := snapshot.NewBundleSink(ctx, input, "parent", cfg, keyFn, nil)
					if e != nil {
						t.Fatal(e)
					}
					defer sink.Close()
					raw, _, err = sink.AbsorbOverlaySource(ctx, source)
					if err != nil {
						t.Fatal(err)
					}
					if _, err = sink.CommitDisk(ctx, []string{raw}); err != nil {
						t.Fatal(err)
					}
					raw, path, err = snapshot.CommittedArtifactRef(sink, raw, "")
				} else {
					raw, path, err = snapshot.NewFileSink(input, "parent", nil, false, nil).AbsorbOverlaySource(ctx, source)
				}
				if err != nil {
					t.Fatal(err)
				}
				parent, err := manifest.ParseRef(raw)
				if err != nil {
					t.Fatal(err)
				}
				parent.Path = path
				raw = parent.String()
				portable := snapshotTestPortable(t)
				portable.Boot.Root = config.PortableRootConfig{Base: "self"}
				portable.Boot.Disks = []config.PortableDiskConfig{{Name: "data", PureBlock: true, PortableRootConfig: config.PortableRootConfig{Base: raw}}}
				admission, err := cfg.WriteAdmission(ctx)
				if err != nil {
					t.Fatal(err)
				}
				plan, err := prepareSnapshotDependencyPlan(ctx, RunOptions{PortableConfig: portable, ManifestCfg: cfg, CustomerKeyFn: keyFn}, nil, []bool{false, false}, output, admission, mode == "bundle")
				if err != nil {
					t.Fatal(err)
				}
				defer plan.Close()
				var replacements map[string]string
				var bundlePath string
				if mode == "bundle" {
					sink, e := snapshot.NewBundleSink(ctx, output, "capture", cfg, keyFn, nil)
					if e != nil {
						t.Fatal(e)
					}
					defer sink.Close()
					replacements, err = plan.Ingest(ctx, sink, nil)
					if err != nil {
						t.Fatal(err)
					}
					upper, _, e := sink.AbsorbOverlaySource(ctx, sparse.Dense(bytes.NewReader(bytes.Repeat([]byte{'U'}, 8192)), 8192))
					if e != nil {
						t.Fatal(e)
					}
					bundlePath, err = sink.CommitDisk(ctx, []string{upper})
				} else {
					replacements, err = plan.Emit(ctx, snapshot.NewFileSink(output, "capture", nil, false, nil), nil)
				}
				if err != nil {
					t.Fatal(err)
				}
				published, err := manifest.ParseRef(replacements[raw])
				if err != nil {
					t.Fatalf("replacement %q: %v", replacements[raw], err)
				}
				if published.Scheme == manifest.RefSchemeManifest {
					published = manifest.Ref{Scheme: manifest.RefSchemeFile, Path: bundlePath, DigestScheme: "manifest", Digest: published.Path}
				} else if !filepath.IsAbs(published.Path) {
					published.Path = filepath.Join(output, published.Path)
				}
				if err = os.RemoveAll(input); err != nil {
					t.Fatal(err)
				}
				opened, err := artifact.OpenFile(ctx, published.Path, published, cfg, keyFn, nil, nil, false)
				if err != nil {
					t.Fatal(err)
				}
				defer opened.Close()
				if (opened.Format() == artifact.FileFormatManifestBundle) != (parentMode == "bundle") {
					t.Fatalf("parent carrier = %v, want %s", opened.Format(), parentMode)
				}
				if published.DigestScheme != parent.DigestScheme || published.Digest != parent.Digest {
					t.Fatalf("parent identity changed: %s -> %s", parent.String(), published.String())
				}
				actual := make([]byte, 8192)
				if _, err = opened.ReadAt(ctx, actual, 0); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(actual, bytes.Repeat([]byte{'P'}, 8192)) {
					t.Fatal("parent bytes changed")
				}
			})
		}
	}
}

func TestImageAssemblyInheritsPayloadCarrier(t *testing.T) {
	for _, sourceMode := range []string{"local", "bundle"} {
		for _, mode := range []string{"local", "bundle"} {
			t.Run(fmt.Sprintf("source-%s/mode-%s", sourceMode, mode), func(t *testing.T) {
				ctx := t.Context()
				input, output := t.TempDir(), t.TempDir()
				keyFn := func() ([32]byte, error) { return [32]byte{0x71, 0x72, 0x73}, nil }
				cfg := &config.ManifestConfig{Manifest: manifest.ManifestSubConfig{WriteGeneration: "G1"}, Chunker: chunker.Config{Mode: "fixed", Fixed: chunker.FixedConfig{Size: "4KiB"}}, Crypto: manifestcrypto.Config{Chunk: "aes", Manifest: "aes"}}
				st, err := artifact.NewProcessStorageWithCustomerKey(cfg, keyFn)
				if err != nil {
					t.Fatal(err)
				}
				defer st.Close()
				publisher, err := artifact.NewDirectoryPublisher(st, input, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer publisher.Close()
				publisher, err = publisher.WithMode(sourceMode)
				if err != nil {
					t.Fatal(err)
				}
				flatPath := filepath.Join(input, "flat.img")
				if err := os.WriteFile(flatPath, lifecycleEROFSFixture(), 0600); err != nil {
					t.Fatal(err)
				}
				if err := image.AppendConfigZip(flatPath, &image.RuntimeConfig{Cmd: []string{"/bin/app"}}); err != nil {
					t.Fatal(err)
				}
				flat, err := os.ReadFile(flatPath)
				if err != nil {
					t.Fatal(err)
				}
				stable, err := sparse.NewSource(bytes.NewReader(flat), uint64(len(flat)), nil)
				if err != nil {
					t.Fatal(err)
				}
				original, err := publisher.PublishSource(ctx, artifact.RoleImage, stable)
				if err != nil {
					t.Fatal(err)
				}
				ref, err := manifest.ParseRef(original.Ref)
				if err != nil {
					t.Fatal(err)
				}
				ref.Path = filepath.Join(input, ref.Path)
				image, err := OpenFlattenedImage(ctx, ref.String(), st, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer image.Close()
				portable := snapshotTestPortable(t)
				portable.Boot.Root = config.PortableRootConfig{Base: "self", Overlay: &config.PortableOverlayConfig{}}
				logical, err := AssembleSandboxE(ctx, image, portable)
				if err != nil {
					t.Fatal(err)
				}
				destination, err := artifact.NewDirectoryPublisher(st, output, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer destination.Close()
				destination, err = destination.WithMode(mode)
				if err != nil {
					t.Fatal(err)
				}
				result, err := destination.PublishSource(ctx, artifact.RoleSandbox, logical)
				if err != nil {
					t.Fatal(err)
				}
				final, err := manifest.ParseRef(result.Ref)
				if err != nil {
					t.Fatal(err)
				}
				opened, err := st.OpenFile(ctx, filepath.Join(output, final.Path), final)
				if err != nil {
					t.Fatal(err)
				}
				if (opened.Format() == artifact.FileFormatManifestBundle) != (sourceMode == "bundle") {
					opened.Close()
					t.Fatalf("assembly carrier = %v, want inherited %s", opened.Format(), sourceMode)
				}
				sandbox, err := sandboxfile.Open(ctx, opened)
				if err != nil {
					t.Fatal(err)
				}
				defer sandbox.Close()
				data := make([]byte, 4096)
				if _, err = sandbox.Payload.ReadAt(ctx, data, 0); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(data, lifecycleEROFSFixture()) {
					t.Fatal("assembly changed image payload")
				}
			})
		}
	}
}
