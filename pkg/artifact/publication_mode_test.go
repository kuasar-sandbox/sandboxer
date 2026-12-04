package artifact

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

func modeStorage(t *testing.T) *ProcessStorage {
	t.Helper()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	st, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	requireDiskIO(t, err)
	t.Cleanup(func() { requireDiskIO(t, st.Close()) })
	return st
}
func modePublisher(t *testing.T, st *ProcessStorage, directory, location, mode string) *Publisher {
	t.Helper()
	p, err := NewPublisher(st, PublicationTarget{Kind: PublicationDirectory, Directory: directory, Location: location}, nil, nil)
	requireDiskIO(t, err)
	p, err = p.WithMode(mode)
	requireDiskIO(t, err)
	t.Cleanup(func() { requireDiskIO(t, p.Close()) })
	return p
}
func modeSource(t *testing.T, st *ProcessStorage, dir, mode string, role LogicalRole, source sparse.Source) string {
	t.Helper()
	ref, err := modePublisher(t, st, dir, "", mode).put(t.Context(), role, source, "")
	requireDiskIO(t, err)
	return ref
}
func modeOpen(t *testing.T, p *Publisher, dir, raw, want string) (*OpenedFile, publishScope) {
	t.Helper()
	stream, scope, err := p.open(t.Context(), raw, publishScope{relativeDir: dir})
	requireDiskIO(t, err)
	opened, ok := stream.(*OpenedFile)
	if !ok {
		t.Fatalf("not a file carrier: %T", stream)
	}
	if (opened.Format() == FileFormatManifestBundle) != (want == "bundle") {
		_ = opened.Close()
		t.Fatalf("carrier for %s = %v, want %s", raw, opened.Format(), want)
	}
	return opened, scope
}

// Both independently selected carriers survive publication and metadata-only
// rewriting, even when a Bundle S refers to a node-local tarstream E.
func TestPublicationInheritsIndependentCarriers(t *testing.T) {
	for _, eMode := range []string{"local", "bundle"} {
		for _, sMode := range []string{"local", "bundle"} {
			for _, mode := range []string{"local", "bundle"} {
				for _, rewrite := range []bool{false, true} {
					for _, named := range []bool{false, true} {
						t.Run(fmt.Sprintf("E-%s/S-%s/mode-%s/rewrite-%t/named-%t", eMode, sMode, mode, rewrite, named), func(t *testing.T) {
							st := modeStorage(t)
							input, output := t.TempDir(), t.TempDir()
							body, _ := publishPortable(t, "")
							eSource, err := sandboxfile.BuildSource(publishSource(t, bytes.Repeat([]byte{0x31}, 8192)), nil, body)
							requireDiskIO(t, err)
							e := modeSource(t, st, input, eMode, RoleSandbox, eSource)
							scfg, err := snapshot.MarshalConfig(&snapshot.Config{Version: 1, SandboxRef: e})
							requireDiskIO(t, err)
							sSource, err := snapshotfile.BuildSource(publishSource(t, bytes.Repeat([]byte{0x42}, 8192)), []byte("{}"), []byte("{}"), scfg)
							requireDiskIO(t, err)
							s := modeSource(t, st, input, sMode, RoleSnapshot, sSource)
							location := ""
							if named {
								location = "published"
							}
							p := modePublisher(t, st, output, location, mode)
							p.locations = config.RefLocations{"published": output}
							opts := RewriteOptions{}
							if rewrite {
								absolute, err := manifest.ParseRef(e)
								requireDiskIO(t, err)
								absolute.Path = filepath.Join(input, absolute.Path)
								opts.Replacements = []RefReplacement{{Old: e, New: absolute.String()}}
							}
							result, err := p.PublishFrozen(t.Context(), FrozenPublishSource{Reference: s, Directory: input}, opts)
							requireDiskIO(t, err)
							report, err := result.Report()
							requireDiskIO(t, err)
							if len(report.RemovedRefs) != 0 {
								t.Fatalf("local inputs entered removedRefs: %+v", report)
							}
							// Publication must be self-contained after removing the private source.
							requireDiskIO(t, os.RemoveAll(input))
							openedS, _ := modeOpen(t, p, output, result.Ref, sMode)
							rootS, err := snapshotfile.Open(t.Context(), openedS)
							requireDiskIO(t, err)
							actual, err := snapshot.ParseConfig(rootS.SnapshotConfig)
							requireDiskIO(t, err)
							if actual.SandboxRef != result.SandboxRef {
								t.Fatalf("E/S report mismatch: %+v", result)
							}
							data := make([]byte, 8192)
							_, err = rootS.Memory.ReadAt(t.Context(), data, 0)
							requireDiskIO(t, err)
							if !bytes.Equal(data, bytes.Repeat([]byte{0x42}, len(data))) {
								t.Fatal("memory changed")
							}
							requireDiskIO(t, rootS.Close())
							openedE, _ := modeOpen(t, p, output, result.SandboxRef, eMode)
							rootE, err := sandboxfile.Open(t.Context(), openedE)
							requireDiskIO(t, err)
							_, err = rootE.Payload.ReadAt(t.Context(), data, 0)
							requireDiskIO(t, err)
							if !bytes.Equal(data, bytes.Repeat([]byte{0x31}, len(data))) {
								t.Fatal("disk changed")
							}
							requireDiskIO(t, rootE.Close())
						})
					}
				}
			}
		}
	}
}

func TestPublicationReductionGeneratesSelectedCarrier(t *testing.T) {
	for _, inputMode := range []string{"local", "bundle"} {
		for _, mode := range []string{"local", "bundle"} {
			t.Run(inputMode+"-to-"+mode, func(t *testing.T) {
				st := modeStorage(t)
				input, output := t.TempDir(), t.TempDir()
				lower := modeSource(t, st, input, inputMode, RoleOverlay, publishSource(t, bytes.Repeat([]byte{0x31}, 8192)))
				cfg, _ := publishPortable(t, lower)
				src, err := sandboxfile.BuildSource(publishSource(t, bytes.Repeat([]byte{0x42}, 8192)), nil, cfg)
				requireDiskIO(t, err)
				e := modeSource(t, st, input, inputMode, RoleSandbox, src)
				p := modePublisher(t, st, output, "", mode)
				result, err := p.PublishFrozen(t.Context(), FrozenPublishSource{Reference: e, Directory: input}, RewriteOptions{ReduceAny: true})
				requireDiskIO(t, err)
				stream, _ := modeOpen(t, p, output, result.Ref, mode)
				root, err := sandboxfile.Open(t.Context(), stream)
				requireDiskIO(t, err)
				defer root.Close()
				if len(root.Portable.Boot.Root.BaseFromRefs) != 0 {
					t.Fatal("reduction kept parents")
				}
				data := make([]byte, 8192)
				_, err = root.Payload.ReadAt(t.Context(), data, 0)
				requireDiskIO(t, err)
				if !bytes.Equal(data, bytes.Repeat([]byte{0x42}, len(data))) {
					t.Fatal("reduction changed bytes")
				}
			})
		}
	}
}

// A persisted memory checkpoint keeps its own carrier while its fixed DIFF
// version creates an E in the independently selected publication mode.
func TestPublicationMemoryCheckpointInheritsAndDiskGenerates(t *testing.T) {
	for _, memoryMode := range []string{"local", "bundle"} {
		for _, mode := range []string{"local", "bundle"} {
			for _, named := range []bool{false, true} {
				t.Run(fmt.Sprintf("memory-%s/mode-%s/named-%t", memoryMode, mode, named), func(t *testing.T) {
					st := modeStorage(t)
					f := newDiffCheckpointFixture(t)
					var sink snapshot.ArtifactSink = snapshot.NewFileSink(f.dir, "memory", nil, false, nil)
					if memoryMode == "bundle" {
						admission, err := st.cfg.WriteAdmission(t.Context())
						requireDiskIO(t, err)
						sink, err = snapshot.NewCheckpointBundleSink(f.dir, "memory", st.cfg, st.CustomerKeyFunc(), admission, nil)
						requireDiskIO(t, err)
					}
					_, path, _ := writeLocalMemory(t, f.dir, "memory", f.ref, nil, nil, "abcdef", 0x3f, 0x3f, 0, false, sink)
					output, location := t.TempDir(), ""
					if named {
						location = "published"
					}
					p := modePublisher(t, st, output, location, mode)
					p.locations = config.RefLocations{"published": output}
					result, err := p.Publish(t.Context(), path)
					requireDiskIO(t, err)
					opened, _ := modeOpen(t, p, output, result.Ref, memoryMode)
					s, err := snapshotfile.Open(t.Context(), opened)
					requireDiskIO(t, err)
					if s.LocalCheckpoint != nil {
						t.Fatal("published S retained node-local memory descriptor")
					}
					assertMemoryPages(t, s.Memory, "DDDDDD", "abcdef")
					requireDiskIO(t, s.Close())
					opened, _ = modeOpen(t, p, output, result.SandboxRef, mode)
					e, err := sandboxfile.Open(t.Context(), opened)
					requireDiskIO(t, err)
					if e.Checkpoint != nil {
						t.Fatal("published E retained DIFF descriptor")
					}
					requireDiskIO(t, e.Close())
					disk, err := st.PublishDisk(t.Context(), PublishDiskRequest{Mode: mode, Source: FrozenPublishSource{Reference: f.path, DiskName: "data-a"}, Target: PublicationTarget{Kind: PublicationDirectory, Directory: output, Location: location}})
					requireDiskIO(t, err)
					opened, _ = modeOpen(t, p, output, disk.Disk.Base, mode)
					requireDiskIO(t, opened.Close())
					got := readExportedDisk(t, st, disk.Disk, output, p.locations)
					if !bytes.Equal(got[:4096], bytes.Repeat([]byte{2}, 4096)) {
						t.Fatal("selected disk changed")
					}
				})
			}
		}
	}
}

func TestPublicationModeKeepsStoreNative(t *testing.T) {
	for _, mode := range []string{"local", "bundle"} {
		t.Run(mode, func(t *testing.T) {
			cfg, st := manifestPublisherFixture(t)
			f := newDiffCheckpointFixture(t)
			p, err := NewManifestPublisher(st, cfg, nil, nil)
			requireDiskIO(t, err)
			defer p.Close()
			p, err = p.WithMode(mode)
			requireDiskIO(t, err)
			result, err := p.Publish(context.Background(), f.path)
			requireDiskIO(t, err)
			ref, err := manifest.ParseRef(result.Ref)
			requireDiskIO(t, err)
			if ref.Scheme != manifest.RefSchemeManifest {
				t.Fatalf("Store emitted a file: %s", result.Ref)
			}
			stream, _, err := p.open(t.Context(), result.Ref, publishScope{})
			requireDiskIO(t, err)
			e, err := sandboxfile.Open(t.Context(), stream)
			requireDiskIO(t, err)
			requireDiskIO(t, e.Close())
		})
	}
}
