package artifact

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tailzip"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

// Pause the real Holder before it writes anything. All publication cases
// must finish using the frozen reader while the save is still blocked.
func (f *versionFixture) holdSave(t *testing.T, task holder.Task) {
	t.Helper()
	entered, proceed := make(chan struct{}), make(chan struct{})
	save := task.Save
	var once sync.Once
	task.Save = func(ctx context.Context, s sparse.Source, r holder.Record) (holder.Completion, fetch.Stream, error) {
		once.Do(func() { close(entered) })
		select {
		case <-ctx.Done():
			return holder.Completion{}, nil, ctx.Err()
		case <-proceed:
		}
		return save(ctx, s, r)
	}
	runtime, err := holder.NewRuntime(f.records, task.Record.Owner, []holder.Task{task}, false)
	requireDiskIO(t, err)
	requireDiskIO(t, runtime.PrepareListener())
	requireDiskIO(t, runtime.PublishProvider())
	done := make(chan error, 1)
	go func() { done <- runtime.Run() }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("premature save: %v", err)
	case <-time.After(10 * time.Second):
		close(proceed)
		t.Fatal("Holder did not prepare")
	}
	t.Cleanup(func() {
		close(proceed)
		select {
		case err := <-done:
			requireDiskIO(t, err)
		case <-time.After(20 * time.Second):
			t.Fatal("save stalled")
		}
	})
}

func publishedMemory(t *testing.T, p *Publisher, dir, ref, format string) *snapshotfile.Root {
	t.Helper()
	opened, _ := modeOpen(t, p, dir, ref, format)
	s, err := snapshotfile.Open(t.Context(), opened)
	requireDiskIO(t, err)
	t.Cleanup(func() { requireDiskIO(t, s.Close()) })
	if s.LocalCheckpoint != nil {
		t.Fatal("published local descriptor")
	}
	return s
}

func TestVersionedMemoryPublicationMode(t *testing.T) {
	for _, pending := range []bool{false, true} {
		t.Run(fmt.Sprintf("pending-%t", pending), func(t *testing.T) {
			st := modeStorage(t)
			disks := newDiffCheckpointFixture(t)
			records, err := holder.NewStore(disks.dir)
			requireDiskIO(t, err)
			f := &versionFixture{storage: st, directory: disks.dir, records: records, publicationSandboxRef: disks.ref}
			if pending {
				f.pauseSave = f.holdSave
			}
			ref, r := f.capture(t, "mode", "", "abcd", 0x0f, 0x0f, 0)
			obj, _, err := memorycheckpoint.ReadObject(f.directory, r.ID)
			requireDiskIO(t, err)
			if !obj.Versioned || r.Complete == pending {
				t.Fatal("unexpected memory state")
			}
			if !pending {
				version, err := memorycheckpoint.ReadVersion(r)
				requireDiskIO(t, err)
				if version == nil {
					t.Fatal("missing DIFF version")
				}
				_, err = diffstore.Probe(filepath.Join(f.directory, version.Output().Path))
				requireDiskIO(t, err)
			}
			for _, format := range []string{"bundle", "local"} {
				for _, location := range []string{"", "published"} {
					t.Run(format+"/"+location, func(t *testing.T) {
						ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
						defer cancel()
						dir := t.TempDir()
						p := modePublisher(t, st, dir, location, format)
						p.locations = config.RefLocations{"published": dir}
						result, err := p.PublishFrozen(ctx, FrozenPublishSource{Reference: ref, Directory: disks.dir}, RewriteOptions{})
						requireDiskIO(t, err)
						s := publishedMemory(t, p, dir, result.Ref, format)
						assertMemoryPages(t, s.Memory, "DDDD", "abcd")
						e, _ := modeOpen(t, p, dir, result.SandboxRef, format)
						requireDiskIO(t, e.Close())
					})
				}
			}
		})
	}
}

type descriptorSink struct {
	snapshot.ArtifactSink
	descriptor snapshot.ArtifactSink
}

func (s descriptorSink) AbsorbSnapshot(ctx context.Context, src sparse.Source) (string, string, error) {
	return s.descriptor.AbsorbSnapshot(ctx, src)
}
func (s descriptorSink) Close() error {
	return errors.Join(s.descriptor.Close(), s.ArtifactSink.Close())
}

func TestLegacyMemoryUsesPayloadCarrierIndependently(t *testing.T) {
	for _, payload := range []string{"local", "bundle"} {
		t.Run(payload, func(t *testing.T) {
			st := modeStorage(t)
			f := newDiffCheckpointFixture(t)
			admission, err := st.cfg.WriteAdmission(t.Context())
			requireDiskIO(t, err)
			bundle, err := snapshot.NewCheckpointBundleSink(f.dir, "legacy", st.cfg, st.CustomerKeyFunc(), admission, nil)
			requireDiskIO(t, err)
			local := snapshot.NewFileSink(f.dir, "legacy", nil, false, nil)
			sink := descriptorSink{local, bundle}
			mode := "bundle"
			if payload == "bundle" {
				sink = descriptorSink{bundle, local}
				mode = "local"
			}
			raw, _, _ := writeLocalMemory(t, f.dir, "old", f.ref, nil, nil, "abcdef", 0x3f, 0x3f, 0, false, sink)
			for _, rewrite := range []bool{false, true} {
				dir := t.TempDir()
				p := modePublisher(t, st, dir, "", mode)
				opts := RewriteOptions{}
				if rewrite {
					e, err := manifest.ParseRef(f.ref)
					requireDiskIO(t, err)
					e.Path = filepath.Join(f.dir, e.Path)
					opts.Replacements = []RefReplacement{{Old: f.ref, New: e.String()}}
				}
				report, err := p.PublishFrozen(t.Context(), FrozenPublishSource{Reference: raw, Directory: f.dir}, opts)
				requireDiskIO(t, err)
				root := publishedMemory(t, p, dir, report.Ref, payload)
				assertMemoryPages(t, root.Memory, "DDDDDD", "abcdef")
			}
		})
	}
}

// The working set is a completed local file. Its history is filtered from
// another S, so that output alone follows the Bundle publication mode.
func TestWorkingSetAndHistoryChooseSeparateFormats(t *testing.T) {
	f := newMemoryCheckpointFixture(t)
	st := modeStorage(t)
	for _, method := range []string{"publish", "rewrite", "reduce", "lower", "lower-rewrite"} {
		t.Run(method, func(t *testing.T) {
			dir := t.TempDir()
			p := modePublisher(t, st, dir, "", "bundle")
			opts := RewriteOptions{ReduceAny: method == "reduce"}
			lower := method == "lower" || method == "lower-rewrite"
			ref := f.ref
			if lower {
				sink := snapshot.NewFileSink(f.directory, "upper", nil, false, nil)
				defer sink.Close()
				ref = rewriteSaveS(t, sink, &snapshot.Config{Version: 1, SandboxRef: f.eRef, FromRefs: []string{f.ref, f.external}}, rewriteSparse(t, checkpointPageBytes("abcdef")))
			}
			if method == "rewrite" || method == "lower-rewrite" {
				ext, err := manifest.ParseRef(f.external)
				requireDiskIO(t, err)
				ext.Path = filepath.Join(f.directory, ext.Path)
				opts.Replacements = []RefReplacement{{Old: f.external, New: ext.String()}}
			}
			report, err := p.PublishFrozen(t.Context(), FrozenPublishSource{Reference: ref, Directory: f.directory}, opts)
			requireDiskIO(t, err)
			format := "local"
			if method == "reduce" {
				format = "bundle"
			}
			root := publishedMemory(t, p, dir, report.Ref, format)
			cfg, err := snapshot.ParseConfig(root.SnapshotConfig)
			requireDiskIO(t, err)
			if method == "reduce" {
				if len(cfg.FromRefs) != 0 || root.MemoryDirty != nil {
					t.Fatal("reduction retained lower references")
				}
				assertMemoryPages(t, root.Memory, "DDZDZD", "bc\x00x\x00x")
				return
			}
			if len(cfg.FromRefs) != 2 {
				t.Fatalf("parent order: %v", cfg.FromRefs)
			}
			h := publishedMemory(t, p, dir, cfg.FromRefs[0], "bundle")
			ext := publishedMemory(t, p, dir, cfg.FromRefs[1], "local")
			assertMemoryPages(t, ext.Memory, "DDDDDD", "xxxxxx")
			if lower {
				if len(h.MemoryDirty) != snapshotfile.DirtyHeaderSize+1 || h.MemoryDirty[snapshotfile.DirtyHeaderSize] != 0x17 {
					t.Fatalf("lower dirty union: %x", h.MemoryDirty)
				}
				assertMemoryPages(t, h.Memory, "DDZDZD", "bc\x00x\x00x")
			} else {
				assertMemoryPages(t, root.Memory, "DDHDZD", "bc\x00x\x00x")
				assertMemoryPages(t, h.Memory, "DHZHHH", "b\x00\x00\x00\x00\x00")
				if len(root.MemoryDirty) != snapshotfile.DirtyHeaderSize+1 || root.MemoryDirty[snapshotfile.DirtyHeaderSize] != 0x12 || h.MemoryDirty != nil {
					t.Fatal("W/H dirty changed")
				}
			}
		})
	}
}

func TestRewriteMemoryVersionAsExplicitReductionTarget(t *testing.T) {
	st := modeStorage(t)
	d := newDiffCheckpointFixture(t)
	store, err := holder.NewStore(d.dir)
	requireDiskIO(t, err)
	f := &versionFixture{storage: st, directory: d.dir, records: store, publicationSandboxRef: d.ref}
	target, _ := f.capture(t, "target", "", "abcd", 15, 15, 0)
	sink := snapshot.NewFileSink(d.dir, "old", nil, false, nil)
	defer sink.Close()
	data := make([]byte, 4*4096)
	for i := range data {
		data[i] = byte('a' + i/4096)
	}
	cfg := &snapshot.Config{Version: 1, SandboxRef: d.ref}
	ref := rewriteSaveS(t, sink, cfg, rewriteSparse(t, data))

	// Neither a descriptor's logical length nor the length of a complete
	// Snapshot establishes the size of its actual memory payload.
	f.descriptorSize = uint64(len(data))
	equal, _ := f.capture(t, "equal", "", "abcd", 15, 15, 0)
	bare, _, err := sink.AbsorbImageSource(t.Context(), rewriteSparse(t, data))
	requireDiskIO(t, err)
	encoded, err := snapshot.MarshalConfig(cfg)
	requireDiskIO(t, err)
	short := rewriteSparse(t, data[:3*4096])
	ordinary, err := snapshotfile.BuildSource(short, []byte("{}"), []byte("{}"), encoded)
	requireDiskIO(t, err)
	state := []byte("{}" + strings.Repeat(" ", len(data)-int(ordinary.Size())))
	ordinary, err = snapshotfile.BuildSource(short, []byte("{}"), state, encoded)
	requireDiskIO(t, err)
	if ordinary.Size() != uint64(len(data)) {
		t.Fatal("expected equal-size archive")
	}
	wrong, _, err := sink.AbsorbSnapshot(t.Context(), ordinary)
	requireDiskIO(t, err)
	absolute := func(raw string) string {
		r, err := manifest.ParseRef(raw)
		requireDiskIO(t, err)
		r.Path = filepath.Join(d.dir, r.Path)
		return r.String()
	}
	for _, tc := range []struct{ name, ref, format string }{
		{"version", target, "bundle"},
		{"equal-descriptor", equal, "bundle"},
		{"bare", bare, "local"},
		{"wrong-capacity", wrong, ""},
	} {
		for _, skip := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/skip-%t", tc.name, skip), func(t *testing.T) {
				dir := t.TempDir()
				p := modePublisher(t, st, dir, "", "bundle")
				opts := RewriteOptions{Reductions: []RefReduction{{Top: absolute(ref), Target: absolute(tc.ref)}}, SkipVerify: skip}
				result, err := p.PublishFrozen(t.Context(), FrozenPublishSource{Reference: absolute(ref)}, opts)
				if tc.format == "" {
					if err == nil || !strings.Contains(err.Error(), "reduction target capacity differs") {
						t.Fatalf("capacity check: %v", err)
					}
					return
				}
				requireDiskIO(t, err)
				s := publishedMemory(t, p, dir, result.Ref, tc.format)
				got := make([]byte, len(data))
				n, err := s.Memory.ReadAt(t.Context(), got, 0)
				if err != nil || n != len(got) || !bytes.Equal(got, data) {
					t.Fatalf("explicit target changed memory: n=%d first=%x err=%v", n, got[:4], err)
				}
			})
		}
	}
}

func TestRewriteBareMemoryWithZIP(t *testing.T) {
	st := modeStorage(t)
	d := newDiffCheckpointFixture(t)
	sink := snapshot.NewFileSink(d.dir, "old", nil, false, nil)
	defer sink.Close()
	absolute := func(raw string) string {
		r, err := manifest.ParseRef(raw)
		requireDiskIO(t, err)
		r.Path = filepath.Join(d.dir, r.Path)
		return r.String()
	}
	for _, count := range []int{3, 64, 65} {
		entries := make([]tailzip.Entry, count)
		for i := range entries {
			entries[i] = tailzip.Entry{Name: fmt.Sprintf("f%03d", i), Body: []byte{1}}
		}
		if count == 3 {
			// A full-size payload carrier identifies bare memory even when
			// its last bytes form a valid three-entry Snapshot archive.
			cfg, err := snapshot.MarshalConfig(&snapshot.Config{Version: 1, SandboxRef: d.ref})
			requireDiskIO(t, err)
			entries = []tailzip.Entry{
				{Name: snapshotfile.ConfigJSONName, Body: []byte("{}")},
				{Name: snapshotfile.StateJSONName, Body: []byte("{}")},
				{Name: snapshotfile.SnapshotCfgName, Body: cfg},
			}
		}
		tail, err := tailzip.EncodeCanonical(entries)
		requireDiskIO(t, err)
		data := bytes.Repeat([]byte("x"), 4*4096)
		copy(data[len(data)-len(tail):], tail)
		top := rewriteSaveS(t, sink, &snapshot.Config{Version: 1, SandboxRef: d.ref}, rewriteSparse(t, data))
		for _, role := range []struct {
			name  string
			write func(context.Context, sparse.Source) (string, string, error)
		}{
			{"memory", sink.AbsorbMemorySource},
			{"image", sink.AbsorbImageSource},
			{"overlay", sink.AbsorbOverlaySource},
		} {
			raw, _, err := role.write(t.Context(), rewriteSparse(t, data))
			requireDiskIO(t, err)
			for _, skip := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/entries-%d/skip-%t", role.name, count, skip), func(t *testing.T) {
					dir := t.TempDir()
					p := modePublisher(t, st, dir, "", "bundle")
					opts := RewriteOptions{Reductions: []RefReduction{{Top: absolute(top), Target: absolute(raw)}}, SkipVerify: skip}
					result, err := p.PublishFrozen(t.Context(), FrozenPublishSource{Reference: absolute(top)}, opts)
					requireDiskIO(t, err)
					s := publishedMemory(t, p, dir, result.Ref, "local")
					got := make([]byte, len(data))
					if n, err := s.Memory.ReadAt(t.Context(), got, 0); n != len(got) || err != nil || !bytes.Equal(got, data) {
						t.Fatalf("bare memory changed: n=%d err=%v", n, err)
					}
				})
			}
		}
	}
}

func TestClaimsMemorySnapshotLiveRole(t *testing.T) {
	tail, err := snapshotfile.BuildZIP([]byte("{}"), []byte("{}"), []byte("version: 1\n"))
	requireDiskIO(t, err)
	data := make([]byte, 16384)
	copy(data[len(data)-len(tail):], tail)
	src := rewriteSparse(t, data)
	size := src.Size()
	ref := manifest.NewLiveObjectRef([32]byte{1}).String()
	for _, tc := range []struct {
		role, entry string
		payload     uint64
		claim       bool
	}{
		{"memory", "memory", size, false},
		{"image", "image", size, false},
		{"overlay", "overlay", size, false},
		{"S", "snapshot", size - uint64(len(tail)), true},
		{"image", "image", size - 1, true},
	} {
		m := live.Metadata{Ref: ref, Role: tc.role, Entry: tc.entry, Size: size, PayloadSize: tc.payload}
		s := &liveHolderSource{Stream: rewriteSourceStream{src}, metadata: m}
		for _, stream := range []fetch.Stream{s, &liveFrozenSource{Source: s}} {
			got, err := claimsMemorySnapshot(t.Context(), stream)
			if err != nil || got != tc.claim {
				t.Errorf("role %s payload %d %T: snapshot=%t error=%v", tc.role, tc.payload, stream, got, err)
			}
		}
	}

	for _, m := range []live.Metadata{
		{Ref: ref, Role: "S", Entry: "memory", Size: size, PayloadSize: size},
		{Ref: ref, Role: "memory", Entry: "memory", Size: size - 1, PayloadSize: size - 1},
		{Ref: ref, Role: "memory", Entry: "memory", Size: size, PayloadSize: size + 1},
	} {
		s := &liveHolderSource{Stream: rewriteSourceStream{src}, metadata: m}
		if _, err := claimsMemorySnapshot(t.Context(), s); err == nil {
			t.Errorf("inconsistent Live metadata accepted: %+v", m)
		}
	}
}
