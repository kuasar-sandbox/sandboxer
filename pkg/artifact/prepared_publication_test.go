package artifact

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tailzip"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

type preparedReader struct {
	*bytes.Reader
	n int
}

func (r *preparedReader) ReadAt(dst []byte, off int64) (int, error) {
	n, e := r.Reader.ReadAt(dst, off)
	r.n += n
	return n, e
}

func TestProviderFullStreamAndTail(t *testing.T) {
	ctx := context.Background()
	for _, entry := range []string{"sandbox", "snapshot"} {
		raw := publishSource(t, bytes.Repeat([]byte{0x53}, 4<<20))
		build := func(payload sparse.Source) sparse.Source {
			var src sparse.Source
			var err error
			if entry == "snapshot" {
				src, err = snapshotfile.BuildSource(payload, []byte("{}"), []byte("{}"), []byte("{}"))
			} else {
				rt, _ := publishPortable(t, "")
				src, err = sandboxfile.BuildSource(payload, nil, rt)
			}
			if err != nil {
				t.Fatal(err)
			}
			return src
		}
		var buf bytes.Buffer
		_, want, err := tarstream.WriteTo(ctx, &buf, entry, build(raw))
		if err != nil {
			t.Fatal(err)
		}
		ra := &preparedReader{Reader: bytes.NewReader(buf.Bytes())}
		opened, _, err := tarstream.SourceAt(ra, int64(buf.Len()), entry)
		if err != nil {
			t.Fatal(err)
		}
		exact := &carrier.ExactManifest{}
		tagged := carrier.Stream(borrowSource(opened), carrier.Info{Format: "bundle", Exact: exact})
		var full, payload sparse.Source
		if entry == "snapshot" {
			root, err := snapshotfile.Open(ctx, tagged)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			full, payload = root.FullStream, root.Memory
		} else {
			root, err := sandboxfile.Open(ctx, tagged)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			full, payload = root.FullStream, root.Payload
		}
		if carrier.Of(full).Exact != exact || carrier.Of(payload).Exact != nil || carrier.Of(payload).Format != "bundle" {
			t.Fatal("incorrect provenance", entry)
		}
		id := full.(tarstream.IdentityProvider)
		n, _, ok := id.PayloadCommitment()
		if !ok || n != payload.Size() {
			t.Fatal("missing payload commitment", entry, n)
		}
		for _, source := range []sparse.Source{full, build(payload)} {
			ra.n = 0
			prepared, err := carrier.Prepare(ctx, entry, source)
			if err != nil {
				t.Fatal(err)
			}
			_, got, err := prepared.CarrierDigest()
			if err != nil || got != want || ra.n != 0 {
				t.Fatal(entry, err, got, want, ra.n)
			}
		}
	}
}

type refusedContent struct {
	sparse.Source
	failure error
}

func (r refusedContent) PrepareTarStream(context.Context, string) (*tarstream.Prepared, error) {
	return nil, r.failure
}

func TestProviderFailureStopsBeforeIO(t *testing.T) {
	ctx := context.Background()
	refused := errors.New("provider failure")
	counter := &failingLocationSource{inner: locationTestSource(t, []byte("abcdef")), fail: 0}
	src := refusedContent{counter, refused}
	fs := newTrackingLocationFileSystem()
	target := locationTestTarget(t.TempDir(), nil, false)
	target.fs = fs
	p := &Publisher{target: target}
	raw, err := p.registerFrozenSource(ctx, RoleOverlay, src)
	if err != nil {
		t.Fatal("registration resolved an unselected view", err)
	}
	disk := &checkpointContent{checkpointStream: &checkpointStream{Source: src}, pin: &pinnedPayload{gate: make(chan struct{}, 1)}}
	defer disk.close()
	for _, view := range []sparse.Source{disk, src, carrier.WithInfo(src, carrier.Info{}), borrowSource(src), p.frozenSources[raw]} {
		if _, err := p.PublishLayer(ctx, RoleOverlay, view); !errors.Is(err, refused) {
			t.Fatal(err)
		}
	}
	runtime, _ := publishPortable(t, "")
	upper, err := sandboxfile.BuildSource(src, nil, runtime)
	if err != nil {
		t.Fatal(err)
	}
	root, err := sandboxfile.Open(ctx, borrowSource(upper))
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	rebuilt, err := sandboxfile.BuildSource(root.Payload, nil, runtime)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = carrier.Prepare(ctx, "sandbox", rebuilt); !errors.Is(err, refused) {
		t.Fatal(err)
	}
	if _, err = target.Put(ctx, RoleOverlay, src); !errors.Is(err, tarstream.ErrInvalidDigest) {
		t.Fatal(err)
	}
	if counter.read.Load() != 0 || fs.creates.Load() != 0 || fs.opens.Load() != 0 {
		t.Fatal("unexpected I/O")
	}
}

func TestProviderSinglePreparationAndReuse(t *testing.T) {
	ctx := context.Background()
	body := bytes.Repeat([]byte{23}, 2<<20)
	count := &failingLocationSource{inner: locationTestSource(t, body), fail: 2 * uint64(len(body))}
	bare := struct{ sparse.Source }{count}
	provider := carrier.Frozen(bare)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := provider.PrepareTarStream(canceled, "overlay"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if _, err := provider.PrepareTarStream(ctx, "overlay"); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if count.read.Load() != uint64(len(body)) {
		t.Fatal(count.read.Load())
	}
	layer := struct {
		sparse.Source
		carrier.TarStreamProvider
	}{bare, provider}
	codec, err := manifestcrypto.NewTarStreamCodec([32]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	target := locationTestTarget(t.TempDir(), codec, true)
	p := &Publisher{target: target}
	first, err := p.PublishLayer(ctx, RoleOverlay, layer)
	if err != nil {
		t.Fatal(err)
	}
	second, err := p.PublishLayer(ctx, RoleOverlay, layer)
	if err != nil || second != first || count.read.Load() != 2*uint64(len(body)) {
		t.Fatal(first, second, err, count.read.Load())
	}
}

func TestProviderPinReuseAndRelease(t *testing.T) {
	ctx := context.Background()
	f := newDiffCheckpointFixture(t)
	storage, _ := NewProcessStorage(nil)
	defer storage.Close()
	pins, err := storage.PinDiffCheckpoints(ctx, f.dir, f.cp)
	if err != nil {
		t.Fatal(err)
	}
	defer pins.Close()
	first := pins.content(ctx, pins.Root)
	defer first.close()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := first.PrepareTarStream(canceled, "sandbox"); !errors.Is(err, context.Canceled) || first.pin.commitment != nil {
		t.Fatal(err)
	}
	a, err := storage.MaterializePinnedCheckpoint(ctx, f.path, nil, t.TempDir(), pins)
	if err != nil || first.pin.commitment == nil {
		t.Fatal("uncached fixed view", err)
	}
	b, err := storage.MaterializePinnedCheckpoint(ctx, f.path, nil, t.TempDir(), pins)
	if err != nil || a.Ref != b.Ref {
		t.Fatal(a, b, err)
	}
	other, err := storage.PinDiffCheckpoints(ctx, f.dir, f.cp)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	fresh := other.content(ctx, other.Root)
	defer fresh.close()
	if fresh.pin.commitment != nil {
		t.Fatal("commitment leaked to another pin")
	}
}

func TestPreparedFinalSizeAndContent(t *testing.T) {
	ctx := context.Background()
	for _, fault := range []string{"stale", "length"} {
		body := bytes.Repeat([]byte{0x41}, 512<<10)
		src := locationTestSource(t, body)
		dir := t.TempDir()
		target := locationTestTarget(dir, nil, false)
		fs := newTrackingLocationFileSystem()
		target.fs = fs
		if fault == "stale" {
			body[2048] ^= 1
		} else {
			fs.wrapCreate = func(path string, f locationWriteFile) locationWriteFile {
				return &hookedLocationWriteFile{base: f, closeHook: func() error { return errors.Join(f.Close(), os.Truncate(path, 64<<10)) }}
			}
		}
		ref, err := target.publishTestSource(ctx, RoleOverlay, src)
		if err == nil || ref != "" || fs.opens.Load() == 0 {
			t.Fatal(fault, ref, err)
		}
		// A source/identity mismatch does not establish that the final cannot
		// be read. Only the independently confirmed truncated file is removed.
		wantFiles := 1
		if fault == "length" {
			wantFiles = 0
		}
		if files, e := os.ReadDir(dir); e != nil || len(files) != wantFiles {
			t.Fatalf("%s: files=%v want=%d readErr=%v publishErr=%v", fault, files, wantFiles, e, err)
		}
	}
}

// A provider may own the whole artifact rather than just the raw payload.
// Opening it, slicing out the payload and rebuilding its ZIP must not turn
// a provider refusal into a silent measurement of the raw bytes.
func TestProviderRefusalOnOpenedArtifact(t *testing.T) {
	for _, entry := range []string{"sandbox", "snapshot"} {
		t.Run(entry, func(t *testing.T) {
			ctx := t.Context()
			runtime, _ := publishPortable(t, "")
			build := func(payload sparse.Source) sparse.Source {
				var full sparse.Source
				var err error
				if entry == "sandbox" {
					full, err = sandboxfile.BuildSource(payload, nil, runtime)
				} else {
					full, err = snapshotfile.BuildSource(payload, []byte("{}"), []byte("{}"), []byte("{}"))
				}
				if err != nil {
					t.Fatal(err)
				}
				return full
			}
			counter := &failingLocationSource{inner: locationTestSource(t, []byte("abcdef")), fail: 0}
			refused := errors.New("whole artifact provider refused")
			full := refusedContent{build(counter), refused}
			wrapped := carrier.Stream(borrowSource(carrier.WithInfo(full, carrier.Info{})), carrier.Info{})
			var payload sparse.Source
			if entry == "sandbox" {
				root, err := sandboxfile.Open(ctx, wrapped)
				if err != nil {
					t.Fatal(err)
				}
				defer root.Close()
				payload = root.Payload
			} else {
				root, err := snapshotfile.Open(ctx, wrapped)
				if err != nil {
					t.Fatal(err)
				}
				defer root.Close()
				payload = root.Memory
			}
			if _, err := carrier.Prepare(ctx, entry, build(payload)); !errors.Is(err, refused) {
				t.Fatalf("got %v, want original refusal", err)
			}
			if n := counter.read.Load(); n != 0 {
				t.Fatalf("unexpected provider fallback read %d", n)
			}
		})
	}
}

func TestOwnedSnapshotHonorsPreparationRefusal(t *testing.T) {
	ctx := t.Context()
	payload := &failingLocationSource{inner: publishSource(t, []byte("abcdef")), fail: ^uint64(0)}
	full, err := snapshotfile.BuildSource(payload, []byte("{}"), []byte("{}"), []byte("{}"))
	if err != nil {
		t.Fatal(err)
	}
	refused := errors.New("snapshot provider refused")
	exact := &carrier.ExactManifest{}
	tagged := carrier.Stream(borrowSource(refusedContent{full, refused}), carrier.Info{Format: "bundle", Exact: exact})
	storage, err := NewProcessStorage(plaintextRefConfig())
	if err != nil {
		t.Fatal(err)
	}
	root, err := OpenOwnedSnapshot(ctx, storage, tagged, SnapshotOpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if carrier.Of(root.FullStream).Exact != exact || carrier.Of(root.Memory).Exact != nil {
		t.Fatal("incorrect Snapshot provenance")
	}
	rebuilt, err := snapshotfile.BuildSource(root.Memory, root.ConfigJSON, root.StateJSON, []byte("{ }"))
	if err != nil {
		t.Fatal(err)
	}
	fs := newTrackingLocationFileSystem()
	target := locationTestTarget(t.TempDir(), nil, false)
	target.fs = fs
	publisher := &Publisher{target: target}
	payload.read.Store(0)
	for _, source := range []sparse.Source{root.FullStream, rebuilt} {
		selected := carrier.WithInfo(source, carrier.Info{Format: "tarstream"})
		if ref, err := publisher.PublishLayer(ctx, RoleSnapshot, selected); ref != "" || !errors.Is(err, refused) {
			t.Fatalf("published ref %q, preparation error %v", ref, err)
		}
	}
	if n := payload.read.Load(); n != 0 || fs.creates.Load() != 0 {
		t.Fatalf("refusal read %d payload bytes and created %d files", n, fs.creates.Load())
	}
}

func TestFrozenSnapshotRetainsProviderAcrossTailChange(t *testing.T) {
	ctx := t.Context()
	raw := &failingLocationSource{inner: publishSource(t, []byte("abcdef")), fail: ^uint64(0)}
	full, err := snapshotfile.BuildSource(raw, []byte("{}"), []byte("{}"), []byte("{}"))
	if err != nil {
		t.Fatal(err)
	}
	publisher := new(Publisher)
	handle, err := publisher.registerFrozenSource(ctx, RoleSnapshot, full)
	if err != nil {
		t.Fatal(err)
	}
	stream := publisher.frozenSources[handle]
	for range 2 {
		if _, err := carrier.Prepare(ctx, "snapshot", stream); err != nil {
			t.Fatal(err)
		}
	}
	root, err := snapshotfile.Open(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	rebuilt, err := snapshotfile.BuildSource(root.Memory, root.ConfigJSON, root.StateJSON, []byte("{ }"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = carrier.Prepare(ctx, "snapshot", rebuilt); err != nil {
		t.Fatal(err)
	}
	if n := raw.read.Load(); n != raw.Size() {
		t.Fatalf("frozen source read %d bytes, want %d", n, raw.Size())
	}
	raw.read.Store(0)
	prefix := tailzip.Section{Source: borrowSource(raw), Length: 4}
	if _, err := carrier.BindSection(prefix).PrepareTarStream(ctx, "snapshot"); err != nil {
		t.Fatal(err)
	}
	if n := raw.read.Load(); n != 4 {
		t.Fatalf("legacy prefix read %d bytes", n)
	}
}

func TestPortableMemoryPreservesResolvedProvider(t *testing.T) {
	ctx := t.Context()
	fixture := newMemoryCheckpointFixture(t)
	root := openLocalFixture(t, fixture)
	defer root.Close()
	refused := errors.New("resolved memory provider refused")
	raw := &failingLocationSource{inner: root.Memory, fail: ^uint64(0)}
	metadata := &snapshotfile.Metadata{ConfigJSON: root.ConfigJSON, StateJSON: root.StateJSON, SnapshotConfig: root.SnapshotConfig, LocalCheckpoint: &root.LocalCheckpoint.Descriptor}
	resolved, err := snapshotfile.ResolveLocal(borrowSource(root.FullStream), metadata, refusedContent{raw, refused}, root.LocalCheckpoint)
	if err != nil {
		t.Fatal(err)
	}
	portable, err := PortableMemoryLayer(ctx, resolved)
	if err != nil {
		t.Fatal(err)
	}
	defer portable.Close()
	fs := newTrackingLocationFileSystem()
	target := locationTestTarget(t.TempDir(), nil, false)
	target.fs = fs
	publisher := &Publisher{target: target}
	if ref, err := publisher.PublishLayer(ctx, RoleSnapshot, portable); !errors.Is(err, refused) || ref != "" {
		t.Fatalf("ref=%q, err=%v", ref, err)
	}
	if raw.read.Load() != 0 || fs.creates.Load() != 0 {
		t.Fatalf("read %d bytes, created %d files", raw.read.Load(), fs.creates.Load())
	}
}

func TestPortableMemoryPayloadBoundary(t *testing.T) {
	ctx := t.Context()
	for _, size := range []uint64{4096, 1 << 40} {
		raw, err := sparse.NewSource(bytes.NewReader(nil), size, []sparse.Extent{{Size: size}})
		if err != nil {
			t.Fatal(err)
		}
		if size == 4096 {
			raw = publishSource(t, bytes.Repeat([]byte{0x53}, int(size)))
		}
		counted := &failingLocationSource{inner: raw, fail: ^uint64(0)}
		root := &snapshotfile.Root{Memory: borrowSource(struct{ sparse.Source }{counted}), ConfigJSON: []byte("{}"), StateJSON: []byte("{}"), SnapshotConfig: []byte("{}"), LocalCheckpoint: &snapshotfile.LocalCheckpointView{Dirty: raw}}
		inner, err := snapshotfile.BuildSource(root.Memory, root.ConfigJSON, root.StateJSON, root.SnapshotConfig)
		if err != nil {
			t.Fatal(err)
		}
		portable, err := PortableMemoryLayer(ctx, root)
		if err != nil {
			t.Fatal(err)
		}
		defer portable.Close()
		want, err := carrier.Prepare(ctx, "snapshot", inner)
		if err != nil {
			t.Fatal(err)
		}
		got, err := carrier.Prepare(ctx, "snapshot", portable)
		if err != nil {
			t.Fatal(err)
		}
		n, commit, ok := got.PayloadCommitment()
		wantID, _ := want.TarStreamDigest("snapshot")
		gotID, _ := got.TarStreamDigest("snapshot")
		if n != size || !ok || gotID != wantID || got.Size() <= size {
			t.Fatalf("payload %d/%d, same identity %v", n, size, gotID == wantID)
		}
		if size != 4096 {
			continue
		}
		dir := t.TempDir()
		pub := &Publisher{target: locationTestTarget(dir, nil, false)}
		ref, err := pub.PublishLayer(ctx, RoleSnapshot, portable)
		if err != nil {
			t.Fatal(err)
		}
		counted.read.Store(0)
		reused, err := pub.PublishLayer(ctx, RoleSnapshot, portable)
		if err != nil || reused != ref || counted.read.Load() != 0 {
			t.Fatalf("repeated publish returned %q, read %d source bytes: %v", reused, counted.read.Load(), err)
		}
		mr, err := manifest.ParseRef(ref)
		if err != nil {
			t.Fatal(err)
		}
		body, err := os.ReadFile(filepath.Join(dir, mr.Path))
		if err != nil {
			t.Fatal(err)
		}
		stored, _, err := tarstream.SourceAt(bytes.NewReader(body), int64(len(body)), "snapshot")
		if err != nil {
			t.Fatal(err)
		}
		reopened, err := snapshotfile.Open(ctx, borrowSource(stored))
		if err != nil {
			t.Fatal(err)
		}
		n, c, ok := reopened.Memory.(tarstream.IdentityProvider).PayloadCommitment()
		if n != size || !ok || c != commit {
			t.Fatalf("reopened payload commitment at %d: %v", n, ok)
		}
		if err := reopened.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func countedOwnedSnapshot(t *testing.T) (*snapshotfile.Root, *failingLocationSource) {
	t.Helper()
	ctx := t.Context()
	raw := &failingLocationSource{inner: publishSource(t, []byte("abcdef")), fail: ^uint64(0)}
	full, err := snapshotfile.BuildSource(raw, []byte("{}"), []byte("{}"), []byte("{}"))
	if err != nil {
		t.Fatal(err)
	}
	storage, err := NewProcessStorage(plaintextRefConfig())
	if err != nil {
		t.Fatal(err)
	}
	root, err := OpenOwnedSnapshot(ctx, storage, borrowSource(full), SnapshotOpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return root, raw
}

func TestOwnedSnapshotReusesPreparedPayload(t *testing.T) {
	ctx := t.Context()
	root, raw := countedOwnedSnapshot(t)
	rebuilt, err := snapshotfile.BuildSource(root.Memory, root.ConfigJSON, root.StateJSON, []byte("{ }"))
	if err != nil {
		t.Fatal(err)
	}
	raw.read.Store(0)
	for _, view := range []sparse.Source{root.FullStream, root.FullStream, rebuilt} {
		if _, err := carrier.Prepare(ctx, "snapshot", view); err != nil {
			t.Fatal(err)
		}
		if n := raw.read.Load(); n != raw.Size() {
			t.Fatalf("read %d payload bytes, want %d", n, raw.Size())
		}
	}
}

func TestSnapshotRebuiltTailPreparesPayloadOnce(t *testing.T) {
	ctx := t.Context()
	root, raw := countedOwnedSnapshot(t)
	var views []sparse.Source
	var digests []string
	for _, tail := range []string{"{}", "{ }"} {
		build := func(payload sparse.Source) sparse.Source {
			v, err := snapshotfile.BuildSource(payload, root.ConfigJSON, root.StateJSON, []byte(tail))
			if err != nil {
				t.Fatal(err)
			}
			return v
		}
		views = append(views, build(root.Memory))
		_, digest, err := tarstream.WriteTo(ctx, io.Discard, "snapshot", build(publishSource(t, []byte("abcdef"))))
		if err != nil {
			t.Fatal(err)
		}
		digests = append(digests, digest)
	}
	if digests[0] == digests[1] {
		t.Fatal("distinct test tails have the same digest")
	}
	raw.read.Store(0)
	raw.fail = 0
	if _, err := carrier.Prepare(ctx, "snapshot", views[0]); !errors.Is(err, errInjectedLocationFailure) {
		t.Fatalf("first preparation error = %v", err)
	}
	raw.fail = ^uint64(0)
	for _, i := range []int{0, 0, 1} {
		p, err := carrier.Prepare(ctx, "snapshot", views[i])
		if err != nil {
			t.Fatal(err)
		}
		_, digest, err := p.CarrierDigest()
		if err != nil || digest != digests[i] || raw.read.Load() != raw.Size() {
			t.Fatalf("view %d digest %q, source bytes %d, error %v", i, digest, raw.read.Load(), err)
		}
	}
	pub := &Publisher{target: locationTestTarget(t.TempDir(), nil, false)}
	ref, err := pub.PublishLayer(ctx, RoleSnapshot, views[0])
	if err != nil {
		t.Fatal(err)
	}
	reused, err := pub.PublishLayer(ctx, RoleSnapshot, views[0])
	if err != nil || reused != ref || raw.read.Load() != 2*raw.Size() {
		t.Fatalf("repeated publication ref %q, source bytes %d, error %v", reused, raw.read.Load(), err)
	}
}

func TestPublishLayerReusesOversizedLegacyOverlay(t *testing.T) {
	// Written by Accelerator 95776915855b with a single Hole of 1 TiB + 4096 bytes.
	const digest = "adc20e0700f709f4baaf66bec75d5022cd0817ded3eba5453a3c70c75e2001ca"
	wire, err := os.ReadFile("testdata/legacy-large-hole.tar")
	if err != nil {
		t.Fatal(err)
	}
	src, _, err := tarstream.SourceAt(bytes.NewReader(wire), int64(len(wire)), "overlay", tarstream.WithExpectedDigest("digest", digest))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, digest+".overlay")
	if err := os.WriteFile(path, wire, 0600); err != nil {
		t.Fatal(err)
	}
	pub := &Publisher{target: locationTestTarget(dir, nil, false)}
	ref, err := pub.PublishLayer(t.Context(), RoleOverlay, src)
	if err != nil {
		t.Fatal(err)
	}
	got, err := manifest.ParseRef(ref)
	if err != nil || got.Digest != digest || got.Path != filepath.Base(path) {
		t.Fatalf("unexpected reused reference %q: %v", ref, err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if ref, err = pub.PublishLayer(t.Context(), RoleOverlay, src); ref != "" || err == nil || !strings.Contains(err.Error(), "presence limit") {
		t.Fatalf("fresh creation returned ref %q, error %v", ref, err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed fresh creation left a destination: %v", err)
	}
}
