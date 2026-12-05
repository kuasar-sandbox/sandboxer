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

// The maintenance API accepts existing E/S references and legacy target
// fields. Exercise those entry points without introducing the main API split.
func modeInputRef(t *testing.T, raw, directory string) string {
	t.Helper()
	ref, err := manifest.ParseRef(raw)
	requireDiskIO(t, err)
	if ref.Scheme == manifest.RefSchemeFile && ref.Location == "" && !filepath.IsAbs(ref.Path) {
		ref.Path = filepath.Join(directory, ref.Path)
	}
	return ref.String()
}

func modeDiskRequest(mode, source, input, name, output, location string) ExportDiskRequest {
	req := ExportDiskRequest{Mode: mode, SourceRef: source, SourceDir: input, DiskName: name}
	if location == "" {
		req.OutputDir = output
	} else {
		req.Upload = true
		req.ToRefLocation = config.RefLocations{location: output}
	}
	return req
}

func modeDiskExport(ctx context.Context, st *ProcessStorage, req ExportDiskRequest) (DiskExportResult, error) {
	if req.Upload {
		return st.ExportDiskWithReport(ctx, req)
	}
	disk, err := st.ExportDisk(ctx, req)
	return DiskExportResult{Disk: disk}, err
}

func modeDiskSource(t *testing.T, st *ProcessStorage, input, parent string) string {
	t.Helper()
	_, cfg := publishPortable(t, "")
	cfg.Version = 2
	cfg.Boot.Disks = []config.PortableDiskConfig{{Name: "work", PureBlock: true, PortableRootConfig: config.PortableRootConfig{Base: parent}}}
	cfg.Mounts = append(cfg.Mounts, config.MountConfig{Type: "disk", Source: "work", Target: "/work"})
	body, err := config.MarshalPortableSandboxConfig(cfg)
	requireDiskIO(t, err)
	source, err := sandboxfile.BuildSource(publishSource(t, make([]byte, 4096)), nil, body)
	requireDiskIO(t, err)
	return modeSource(t, st, input, "local", RoleSandbox, source)
}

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
	var p *Publisher
	var err error
	if location == "" {
		p, err = NewDirectoryPublisher(st, directory, nil, nil)
	} else {
		p, err = NewLocationPublisher(st, location, directory, nil, nil)
	}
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
							result, err := p.PublishWithOptions(t.Context(), modeInputRef(t, s, input), opts)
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
				result, err := p.PublishWithOptions(t.Context(), modeInputRef(t, e, input), RewriteOptions{ReduceAny: true})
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
					disk, err := modeDiskExport(t.Context(), st, modeDiskRequest(mode, f.path, "", "data-a", output, location))
					requireDiskIO(t, err)
					opened, _ = modeOpen(t, p, output, disk.Disk.Base, mode)
					requireDiskIO(t, opened.Close())
					got := readExportedDisk(t, st, disk.Disk, p.locations)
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

// Extracting an existing disk changes its E envelope, not its payload.
// Both the disk and the enclosing E retain their own actual carriers.
func TestPublicationExtractedDiskInheritsCarrier(t *testing.T) {
	for _, parentMode := range []string{"local", "bundle"} {
		for _, rootMode := range []string{"local", "bundle"} {
			for _, mode := range []string{"local", "bundle"} {
				for _, rewrite := range []bool{false, true} {
					for _, named := range []bool{false, true} {
						t.Run(fmt.Sprintf("parent-%s/root-%s/mode-%s/rewrite-%t/named-%t", parentMode, rootMode, mode, rewrite, named), func(t *testing.T) {
							st := modeStorage(t)
							input, output := t.TempDir(), t.TempDir()
							body, _ := publishPortable(t, "")
							parentBytes := bytes.Repeat([]byte{0x31}, 8192)
							parentSource, err := sandboxfile.BuildSource(publishSource(t, parentBytes), nil, body)
							requireDiskIO(t, err)
							parent := modeSource(t, st, input, parentMode, RoleSandbox, parentSource)
							body, _ = publishPortable(t, parent)
							rootBytes := bytes.Repeat([]byte{0x42}, 8192)
							rootSource, err := sandboxfile.BuildSource(publishSource(t, rootBytes), nil, body)
							requireDiskIO(t, err)
							source := modeSource(t, st, input, rootMode, RoleSandbox, rootSource)
							location := ""
							if named {
								location = "published"
							}
							publisher := modePublisher(t, st, output, location, mode)
							publisher.locations = config.RefLocations{"published": output}
							opts := RewriteOptions{}
							if rewrite {
								absolute, err := manifest.ParseRef(parent)
								requireDiskIO(t, err)
								absolute.Path = filepath.Join(input, absolute.Path)
								opts.Replacements = []RefReplacement{{Old: parent, New: absolute.String()}}
							}
							result, err := publisher.PublishWithOptions(t.Context(), modeInputRef(t, source, input), opts)
							requireDiskIO(t, err)
							report, err := result.Report()
							requireDiskIO(t, err)
							if len(report.RemovedRefs) != 0 {
								t.Fatalf("local inputs entered removedRefs: %+v", report)
							}
							requireDiskIO(t, os.RemoveAll(input))
							opened, _ := modeOpen(t, publisher, output, result.Ref, rootMode)
							root, err := sandboxfile.Open(t.Context(), opened)
							requireDiskIO(t, err)
							defer root.Close()
							if len(root.Portable.Boot.Root.BaseFromRefs) != 1 {
								t.Fatalf("parent layers changed: %+v", root.Portable.Boot.Root)
							}
							disk, _ := modeOpen(t, publisher, output, root.Portable.Boot.Root.BaseFromRefs[0], parentMode)
							defer disk.Close()
							if disk.Size() != uint64(len(parentBytes)) {
								t.Fatalf("extracted disk retains E metadata: size=%d", disk.Size())
							}
							got := make([]byte, len(parentBytes))
							_, err = disk.ReadAt(t.Context(), got, 0)
							requireDiskIO(t, err)
							if !bytes.Equal(got, parentBytes) {
								t.Fatal("parent disk bytes changed")
							}
							_, err = root.Payload.ReadAt(t.Context(), got, 0)
							requireDiskIO(t, err)
							if !bytes.Equal(got, rootBytes) {
								t.Fatal("root disk bytes changed")
							}
						})
					}
				}
			}
		}
	}
}

func TestDiskPublicationExtractedPayloadInheritsCarrier(t *testing.T) {
	for _, parentMode := range []string{"local", "bundle"} {
		for _, mode := range []string{"local", "bundle"} {
			for _, snapshotRoot := range []bool{false, true} {
				for _, named := range []bool{false, true} {
					t.Run(fmt.Sprintf("parent-%s/mode-%s/snapshot-%t/named-%t", parentMode, mode, snapshotRoot, named), func(t *testing.T) {
						st := modeStorage(t)
						input, output := t.TempDir(), filepath.Join(t.TempDir(), "missing", "disk-export")
						body, _ := publishPortable(t, "")
						want := bytes.Repeat([]byte{0x31}, 8192)
						parentSource, err := sandboxfile.BuildSource(publishSource(t, want), nil, body)
						requireDiskIO(t, err)
						parent := modeSource(t, st, input, parentMode, RoleSandbox, parentSource)
						_, portable := publishPortable(t, "")
						portable.Boot.Disks = []config.PortableDiskConfig{{Name: "work", PortableRootConfig: config.PortableRootConfig{Base: parent}}}
						portable.Mounts = append(portable.Mounts, config.MountConfig{Type: "disk", Source: "work", Target: "/work"})
						body, err = config.MarshalPortableSandboxConfig(portable)
						requireDiskIO(t, err)
						source, err := sandboxfile.BuildSource(publishSource(t, make([]byte, 4096)), nil, body)
						requireDiskIO(t, err)
						rootMode := "local"
						if parentMode == "local" {
							rootMode = "bundle"
						}
						ref := modeSource(t, st, input, rootMode, RoleSandbox, source)
						if snapshotRoot {
							cfg, err := snapshot.MarshalConfig(&snapshot.Config{Version: 1, SandboxRef: ref})
							requireDiskIO(t, err)
							source, err := snapshotfile.BuildSource(publishSource(t, make([]byte, 4096)), []byte("{}"), []byte("{}"), cfg)
							requireDiskIO(t, err)
							ref = modeSource(t, st, input, rootMode, RoleSnapshot, source)
						}
						location := ""
						if named {
							location = "published"
						}
						result, err := modeDiskExport(t.Context(), st, modeDiskRequest(mode, ref, input, "work", output, location))
						requireDiskIO(t, err)
						if len(result.RemovedRefs) != 0 || len(result.Disk.BaseFromRefs) != 0 {
							t.Fatalf("extracted disk refs changed: %+v", result)
						}
						requireDiskIO(t, os.RemoveAll(input))
						publisher := modePublisher(t, st, output, location, mode)
						publisher.locations = config.RefLocations{"published": output}
						disk, _ := modeOpen(t, publisher, output, result.Disk.Base, parentMode)
						defer func() { requireDiskIO(t, disk.Close()) }()
						if disk.Size() != uint64(len(want)) {
							t.Fatalf("extracted disk retains E metadata: size=%d", disk.Size())
						}
						got := make([]byte, len(want))
						_, err = disk.ReadAt(t.Context(), got, 0)
						requireDiskIO(t, err)
						if !bytes.Equal(got, want) {
							t.Fatal("disk payload changed")
						}
					})
				}
			}
		}
	}
}

// A different node chunker cannot change the identity of a copied disk layer.
func TestDiskPublicationPreservesExistingBundleIdentity(t *testing.T) {
	for _, generation := range []string{"G1", "G2"} {
		for _, mode := range []string{"local", "bundle"} {
			for _, named := range []bool{false, true} {
				t.Run(fmt.Sprintf("generation-%s/mode-%s/named-%t", generation, mode, named), func(t *testing.T) {
					st := modeStorage(t)
					parentCfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
					parentCfg.Chunker.Fixed.Size = "8KiB"
					parentCfg.Manifest.WriteGeneration = generation
					parentStorage, err := NewProcessStorageWithCustomerKey(parentCfg, func() ([32]byte, error) { return key, nil })
					requireDiskIO(t, err)
					defer parentStorage.Close()
					input, output := t.TempDir(), t.TempDir()
					parent := modeSource(t, parentStorage, input, "bundle", RoleOverlay, publishSource(t, bytes.Repeat([]byte{0x37}, 8192)))
					old, err := manifest.ParseRef(parent)
					requireDiskIO(t, err)
					location := ""
					if named {
						location = "published"
					}
					source := modeDiskSource(t, st, input, parent)
					result, err := modeDiskExport(t.Context(), st, modeDiskRequest(mode, source, input, "work", output, location))
					requireDiskIO(t, err)
					actual, err := manifest.ParseRef(result.Disk.Base)
					requireDiskIO(t, err)
					if actual.DigestScheme != old.DigestScheme || actual.Digest != old.Digest {
						t.Fatalf("copied disk identity changed: %s -> %s", old.String(), actual.String())
					}
					requireDiskIO(t, os.RemoveAll(input))
					if got := readExportedDisk(t, st, result.Disk, config.RefLocations{"published": output}); !bytes.Equal(got, bytes.Repeat([]byte{0x37}, 8192)) {
						t.Fatal("copied bytes changed")
					}
				})
			}
		}
	}

}

func TestDiskPublicationStorePreservesExistingBundleIdentity(t *testing.T) {
	for _, mode := range []string{"local", "bundle"} {
		t.Run(mode, func(t *testing.T) {
			cfg, st := manifestPublisherFixture(t)
			parentCfg := *cfg
			parentCfg.Store.Endpoint = ""
			parentCfg.Chunker.Fixed.Size = "8KiB"
			parentStorage, err := NewProcessStorageWithCustomerKey(&parentCfg, st.CustomerKeyFunc())
			requireDiskIO(t, err)
			defer parentStorage.Close()
			input := t.TempDir()
			body := bytes.Repeat([]byte{0x37}, 8192)
			parent := modeSource(t, parentStorage, input, "bundle", RoleOverlay, publishSource(t, body))
			old, err := manifest.ParseRef(parent)
			requireDiskIO(t, err)
			source := modeDiskSource(t, st, input, parent)
			result, err := st.ExportDiskWithReport(t.Context(), ExportDiskRequest{Mode: mode, SourceRef: source, SourceDir: input, DiskName: "work", Upload: true})
			requireDiskIO(t, err)
			if result.Disk.Base != "manifest://"+old.Digest {
				t.Fatalf("Store copy changed identity: %s -> %s", old.String(), result.Disk.Base)
			}
			requireDiskIO(t, os.RemoveAll(input))
			if got := readExportedDisk(t, st, result.Disk); !bytes.Equal(got, body) {
				t.Fatal("Store copy changed payload")
			}
		})
	}
}

// NewManifestPublisher accepts a target config independently from storage.
// Borrowed Bundle sources must retain their exact identity in this arrangement.
func TestBorrowedBundleUsesExplicitStoreConfiguration(t *testing.T) {
	for _, root := range []bool{false, true} {
		t.Run(fmt.Sprintf("root-%t", root), func(t *testing.T) {
			cfg, origin := manifestPublisherFixture(t)
			parentCfg := *cfg
			parentCfg.Chunker.Fixed.Size = "8KiB"
			parentStorage, err := NewProcessStorageWithCustomerKey(&parentCfg, origin.CustomerKeyFunc())
			requireDiskIO(t, err)
			defer parentStorage.Close()
			input := t.TempDir()
			body := bytes.Repeat([]byte{0x37}, 8192)
			source, role := publishSource(t, body), RoleOverlay
			if root {
				config, _ := publishPortable(t, "")
				source, err = sandboxfile.BuildSource(source, nil, config)
				requireDiskIO(t, err)
				role = RoleSandbox
			}
			parent := modeSource(t, parentStorage, input, "bundle", role, source)
			old, err := manifest.ParseRef(parent)
			requireDiskIO(t, err)
			opener := modePublisher(t, origin, t.TempDir(), "", "local")
			borrowed, _, err := opener.open(t.Context(), parent, publishScope{relativeDir: input})
			requireDiskIO(t, err)
			defer borrowed.Close()
			destination, err := NewProcessStorageWithCustomerKey(nil, origin.CustomerKeyFunc())
			requireDiskIO(t, err)
			defer destination.Close()
			publisher, err := NewManifestPublisher(destination, cfg, nil, nil)
			requireDiskIO(t, err)
			defer publisher.Close()
			var ref string
			if root {
				result, err := publisher.PublishSource(t.Context(), role, borrowed)
				requireDiskIO(t, err)
				ref = result.Ref
				if result.SandboxRef != ref {
					t.Fatal("root report lost sandbox reference")
				}
			} else {
				ref, err = publisher.PublishLayer(t.Context(), role, borrowed)
				requireDiskIO(t, err)
			}
			if ref != "manifest://"+old.Digest {
				t.Fatalf("borrowed Bundle identity changed: %s -> %s", parent, ref)
			}
			// Publication neither takes ownership nor closes a borrowed source.
			probe := make([]byte, 1)
			_, err = borrowed.ReadAt(t.Context(), probe, 0)
			requireDiskIO(t, err)
			requireDiskIO(t, os.RemoveAll(input))
			published, _, err := opener.open(t.Context(), ref, publishScope{})
			requireDiskIO(t, err)
			defer published.Close()
			payload := published
			if root {
				sandbox, err := sandboxfile.Open(t.Context(), published)
				requireDiskIO(t, err)
				defer sandbox.Close()
				payload = sandbox.Payload
			}
			got := make([]byte, len(body))
			_, err = payload.ReadAt(t.Context(), got, 0)
			requireDiskIO(t, err)
			if !bytes.Equal(got, body) {
				t.Fatal("Store copy changed borrowed payload")
			}
		})
	}
}

// An explicit reduction reuses the selected target's existing payload. Its
// carrier follows that target, independently of the original root and mode.
func TestPublicationExplicitReductionInheritsPayloadCarrier(t *testing.T) {
	for _, memory := range []bool{false, true} {
		for _, rootMode := range []string{"local", "bundle"} {
			targetMode := "bundle"
			if rootMode == "bundle" {
				targetMode = "local"
			}
			for _, mode := range []string{"local", "bundle"} {
				for _, skip := range []bool{false, true} {
					for _, named := range []bool{false, true} {
						t.Run(fmt.Sprintf("memory-%t/root-%s/target-%s/mode-%s/skip-%t/named-%t", memory, rootMode, targetMode, mode, skip, named), func(t *testing.T) {
							st := modeStorage(t)
							input, output := t.TempDir(), t.TempDir()
							lowerBytes := bytes.Repeat([]byte{0x31}, 8192)
							upperBytes := bytes.Repeat([]byte{0x42}, 8192)
							want := append([]byte(nil), upperBytes...)
							copy(want[4096:], lowerBytes[4096:])
							upper := rewriteSparse(t, upperBytes, sparse.Extent{Offset: 4096, Size: 4096})
							var original string
							if memory {
								body, _ := publishPortable(t, "")
								eSource, err := sandboxfile.BuildSource(publishSource(t, lowerBytes), nil, body)
								requireDiskIO(t, err)
								e := modeSource(t, st, input, rootMode, RoleSandbox, eSource)
								makeSnapshot := func(payload sparse.Source, parents []string) string {
									cfg, err := snapshot.MarshalConfig(&snapshot.Config{Version: 1, SandboxRef: e, FromRefs: parents})
									requireDiskIO(t, err)
									source, err := snapshotfile.BuildSource(payload, []byte(`{"fixture":true}`), []byte(`{"ticks":42}`), cfg)
									requireDiskIO(t, err)
									return modeSource(t, st, input, rootMode, RoleSnapshot, source)
								}
								lower := makeSnapshot(publishSource(t, lowerBytes), nil)
								original = makeSnapshot(upper, []string{lower})
							} else {
								lower := modeSource(t, st, input, rootMode, RoleOverlay, publishSource(t, lowerBytes))
								body, _ := publishPortable(t, lower)
								source, err := sandboxfile.BuildSource(upper, nil, body)
								requireDiskIO(t, err)
								original = modeSource(t, st, input, rootMode, RoleSandbox, source)
							}
							target := modeSource(t, st, input, targetMode, RoleOverlay, publishSource(t, want))
							absolute := func(raw string) string {
								ref, err := manifest.ParseRef(raw)
								requireDiskIO(t, err)
								ref.Path = filepath.Join(input, ref.Path)
								return ref.String()
							}
							location := ""
							if named {
								location = "published"
							}
							p := modePublisher(t, st, output, location, mode)
							p.locations = config.RefLocations{"published": output}
							rootRef := absolute(original)
							result, err := p.PublishWithOptions(t.Context(), rootRef, RewriteOptions{Reductions: []RefReduction{{Top: rootRef, Target: absolute(target)}}, SkipVerify: skip})
							requireDiskIO(t, err)
							report, err := result.Report()
							requireDiskIO(t, err)
							if len(report.RemovedRefs) != 0 {
								t.Fatalf("local inputs entered removedRefs: %+v", report)
							}
							requireDiskIO(t, os.RemoveAll(input))
							opened, _ := modeOpen(t, p, output, result.Ref, targetMode)
							var payload sparse.Source
							if memory {
								root, err := snapshotfile.Open(t.Context(), opened)
								requireDiskIO(t, err)
								defer root.Close()
								cfg, err := snapshot.ParseConfig(root.SnapshotConfig)
								requireDiskIO(t, err)
								if len(cfg.FromRefs) != 0 || cfg.SandboxRef != result.SandboxRef || string(root.StateJSON) != `{"ticks":42}` || string(root.ConfigJSON) != `{"fixture":true}` {
									t.Fatalf("snapshot state or references changed: %+v", cfg)
								}
								e, _ := modeOpen(t, p, output, result.SandboxRef, rootMode)
								requireDiskIO(t, e.Close())
								payload = root.Memory
							} else {
								root, err := sandboxfile.Open(t.Context(), opened)
								requireDiskIO(t, err)
								defer root.Close()
								if len(root.Portable.Boot.Root.BaseFromRefs) != 0 {
									t.Fatal("explicit reduction kept parents")
								}
								payload = root.Payload
							}
							got, err := readPublishSource(t.Context(), payload)
							requireDiskIO(t, err)
							if !bytes.Equal(got, want) {
								t.Fatal("explicit reduction changed payload bytes")
							}
						})
					}
				}
			}
		}
	}
}
