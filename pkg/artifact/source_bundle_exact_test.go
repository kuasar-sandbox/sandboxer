package artifact

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestbundle "github.com/kuasar-sandbox/accelerator/pkg/manifest/bundle"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/ingest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
)

// Count actual reads of the encrypted Chunk independently of index reads.
type exactBundleFixture struct {
	source            sparse.Source
	exact             carrier.ExactManifest
	data              []byte
	start, end        int64
	reads, chunkBytes int64
}

func (f *exactBundleFixture) ReadAt(b []byte, off int64) (int, error) {
	n, err := bytes.NewReader(f.data).ReadAt(b, off)
	f.reads++
	f.chunkBytes += max(0, min(f.end, off+int64(n))-max(f.start, off))
	return n, err
}

func newExactBundleFixture(t *testing.T, target *bundleSourceWriter, value byte) *exactBundleFixture {
	t.Helper()
	ctx := context.Background()
	var encoded bytes.Buffer
	writer, err := manifestbundle.NewWriter(&encoded, target.admission, manifestbundle.WriterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ingester, err := target.cfg.NewIngesterWithWriter(target.keyFn, nil, writer)
	if err != nil {
		t.Fatal(err)
	}
	raw := publishSource(t, bytes.Repeat([]byte{value}, 4096))
	result, err := ingester.Ingest(ctx, raw, ingest.IngestOption{})
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Finalize(result.ManifestKey); err != nil {
		t.Fatal(err)
	}
	f := &exactBundleFixture{data: encoded.Bytes()}
	z, err := zip.NewReader(bytes.NewReader(f.data), int64(len(f.data)))
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range z.File {
		if strings.HasPrefix(file.Name, "chunk/") {
			f.start, err = file.DataOffset()
			if err != nil {
				t.Fatal(err)
			}
			f.end = f.start + int64(file.CompressedSize64)
		}
	}
	if f.end <= f.start {
		t.Fatal("missing fixture Chunk")
	}
	reader, err := manifestbundle.NewReader(f, int64(len(f.data)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	f.reads, f.chunkBytes = 0, 0
	f.exact = carrier.ExactManifest{Reader: reader, Key: result.ManifestKey}
	f.source = carrier.WithInfo(&failingBundleSource{Source: raw, err: errors.New("exact input was re-ingested")}, carrier.Info{Format: "bundle", Exact: &f.exact})
	return f
}

func TestBundleExactDiskIdentityAndReuse(t *testing.T) {
	ctx := context.Background()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalRequired)
	dir := t.TempDir()
	target := newSourceBundlePublisher(t, cfg, key, dir).target.(*singleRootBundleTarget).bundleSourceWriter
	a, b := newExactBundleFixture(t, target, 1), newExactBundleFixture(t, target, 2)
	fs := newTrackingLocationFileSystem()
	target.fs = fs
	fs.wrapCreate = func(_ string, out locationWriteFile) locationWriteFile {
		if a.reads != 0 || b.reads != 0 {
			t.Errorf("exact sources read before creation: %d %d", a.reads, b.reads)
		}
		return out
	}
	sources := []sparse.Source{a.source, b.source, a.source}
	refs, err := target.PutDisk(ctx, sources)
	if err != nil {
		t.Fatal(err)
	}
	fs.wrapCreate = nil
	if len(refs) != 3 || refs[0] != refs[2] || refs[0] == refs[1] {
		t.Fatalf("ordered refs %q", refs)
	}
	ordered := []store.ContentKey{a.exact.Key, b.exact.Key, a.exact.Key}
	graph := sha256.New()
	for _, k := range ordered {
		_, _ = graph.Write(k[:])
	}
	basename := fmt.Sprintf("disk-%x.bundle", graph.Sum(nil))
	for i, k := range ordered {
		r, err := manifest.ParseRef(refs[i])
		if err != nil || r.Path != basename || r.Digest != manifest.HexKey(k) {
			t.Fatalf("layer %d: %v, %v", i, r, err)
		}
	}
	checkReads := func() {
		t.Helper()
		for _, src := range []*exactBundleFixture{a, b} {
			if src.chunkBytes != src.end-src.start {
				t.Fatalf("read %d bytes, want one Chunk (%d)", src.chunkBytes, src.end-src.start)
			}
			src.chunkBytes = 0
		}
	}
	checkReads()
	again, err := target.PutDisk(ctx, sources)
	if err != nil || !slices.Equal(refs, again) || fs.creates.Load() != 1 {
		t.Fatalf("reuse %q, %v, creates=%d", again, err, fs.creates.Load())
	}
	checkReads()

	// The same complete set in a different ZIP order is valid for both roots.
	// Reuse still requires the expected physical representation.
	other, err := target.PutDisk(ctx, []sparse.Source{b.source, a.source})
	if err != nil {
		t.Fatal(err)
	}
	reversed, err := manifest.ParseRef(other[0])
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, basename)
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := os.ReadFile(filepath.Join(dir, reversed.Path))
	if err != nil || len(replacement) != len(original) || bytes.Equal(original, replacement) {
		t.Fatalf("expected different equal-size ZIP: %v", err)
	}
	if err := os.WriteFile(path, replacement, 0o600); err != nil {
		t.Fatal(err)
	}
	target.retry = locationRetryPolicy{window: time.Millisecond}
	if result, err := target.PutDisk(ctx, sources); len(result) != 0 || !errors.Is(err, errLocationFinalMismatch) || !strings.Contains(err.Error(), "physical Bundle bytes differ") {
		t.Fatalf("accepted other ZIP or failed before physical comparison: %q, %v", result, err)
	}
}

func TestBundleExactChecksEverySelectedReader(t *testing.T) {
	ctx := context.Background()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalRequired)
	dir := t.TempDir()
	target := newSourceBundlePublisher(t, cfg, key, dir).target.(*singleRootBundleTarget).bundleSourceWriter
	a, b := newExactBundleFixture(t, target, 3), newExactBundleFixture(t, target, 3)
	if a.exact.Key != b.exact.Key {
		t.Fatal("expected repeated Manifest key")
	}
	fs := newTrackingLocationFileSystem()
	target.fs = fs
	b.data[b.start] ^= 1
	if refs, err := target.PutDisk(ctx, []sparse.Source{a.source, b.source}); err == nil || len(refs) != 0 || fs.creates.Load() != 1 || b.chunkBytes == 0 {
		t.Fatalf("corrupt second reader: refs=%q, err=%v, creates=%d, reads=%d", refs, err, fs.creates.Load(), b.chunkBytes)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatal(entries, err)
	}
	b.exact.Key[0] ^= 1
	if ref, err := target.Put(ctx, RoleOverlay, b.source); err == nil || ref != "" || fs.creates.Load() != 1 {
		t.Fatal("missing manifest reached output", ref, err)
	}
	target.admission.Salt[0] ^= 1
	if ref, err := target.Put(ctx, RoleOverlay, a.source); err == nil || ref != "" || fs.creates.Load() != 1 {
		t.Fatal("mismatched admission reached output", ref, err)
	}
}

func TestBundleExactPreservesCompleteFileWithoutExpectedPhysicalDigest(t *testing.T) {
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	directory := t.TempDir()
	target := newSourceBundlePublisher(t, cfg, key, directory).target.(*singleRootBundleTarget).bundleSourceWriter
	source := newExactBundleFixture(t, target, 7)
	fs := newTrackingLocationFileSystem()
	target.fs = fs
	failure := errors.New("late Bundle finalization write error")
	fs.wrapCreate = func(_ string, file locationWriteFile) locationWriteFile {
		written := 0
		return &hookedLocationWriteFile{base: file, writeHook: func(body []byte) (int, error) {
			n, err := file.Write(body)
			written += n
			if err == nil && written == len(source.data) {
				// The complete archive is readable, but encode did not finish
				// recording its expected physical representation.
				err = failure
			}
			return n, err
		}}
	}
	ref, err := target.Put(t.Context(), RoleOverlay, source.source)
	if ref != "" || !errors.Is(err, failure) || !strings.Contains(err.Error(), "expected physical digest is unavailable") {
		t.Fatalf("unknown physical identity: ref=%q err=%v", ref, err)
	}
	if errors.Is(err, errLocationFinalIncomplete) {
		t.Fatalf("missing expectation classified as incomplete target: %v", err)
	}
	path := filepath.Join(directory, manifest.HexKey(source.exact.Key)+".bundle")
	actual, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(actual, source.data) {
		t.Fatalf("complete Bundle with unconfirmed publication was removed: %v", err)
	}
	requireCompletePublishedBundle(t, path, cfg, key)
}

func TestBundleExactSingleAndMixedInputs(t *testing.T) {
	ctx := context.Background()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	dir := t.TempDir()
	target := newSourceBundlePublisher(t, cfg, key, dir).target.(*singleRootBundleTarget).bundleSourceWriter
	src := newExactBundleFixture(t, target, 1)
	raw, err := target.Put(ctx, RoleOverlay, src.source)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := manifest.ParseRef(raw)
	if err != nil || ref.Path != manifest.HexKey(src.exact.Key)+".bundle" || src.chunkBytes != src.end-src.start {
		t.Fatalf("single exact layer: %v, %v, %d bytes", ref, err, src.chunkBytes)
	}
	actual, err := os.ReadFile(filepath.Join(dir, ref.Path))
	if err != nil || !bytes.Equal(actual, src.data) {
		t.Fatal("different single Manifest encoding", err)
	}
	// Generated layers still need a discovery pass. Compare against an
	// independently encoded disk with both layers generated.
	generated := publishSource(t, bytes.Repeat([]byte{4}, 4096))
	mixed, err := target.PutDisk(ctx, []sparse.Source{src.source, generated})
	if err != nil {
		t.Fatal(err)
	}
	both, err := target.PutDisk(ctx, []sparse.Source{publishSource(t, bytes.Repeat([]byte{1}, 4096)), generated})
	if err != nil || !slices.Equal(mixed, both) {
		t.Fatalf("mixed %q generated %q: %v", mixed, both, err)
	}
}

type bundleChunkCounter struct {
	*bytes.Reader
	chunks [][2]int64
	read   int64
}

func (c *bundleChunkCounter) ReadAt(p []byte, off int64) (int, error) {
	n, err := c.Reader.ReadAt(p, off)
	for _, span := range c.chunks {
		c.read += max(0, min(off+int64(n), span[1])-max(off, span[0]))
	}
	return n, err
}

func TestBundleExactSharesChunksAcrossManifests(t *testing.T) {
	ctx := t.Context()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalRequired)
	target := newSourceBundlePublisher(t, cfg, key, t.TempDir()).target.(*singleRootBundleTarget).bundleSourceWriter
	var body bytes.Buffer
	writer, err := manifestbundle.NewWriter(&body, target.admission, manifestbundle.WriterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ingester, err := target.cfg.NewIngesterWithWriter(target.keyFn, nil, writer)
	if err != nil {
		t.Fatal(err)
	}
	var keys []store.ContentKey
	var layers []sparse.Source
	for _, value := range []byte{2, 3} {
		data := bytes.Repeat([]byte{1}, 3*4096)
		copy(data[2*4096:], bytes.Repeat([]byte{value}, 4096))
		src, err := sparse.NewSource(bytes.NewReader(data), uint64(len(data)), []sparse.Extent{{Offset: 4096, Size: 4096}})
		if err != nil {
			t.Fatal(err)
		}
		result, err := ingester.Ingest(ctx, src, ingest.IngestOption{})
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, result.ManifestKey)
		layers = append(layers, src)
	}
	if err := writer.Finalize(keys[0]); err != nil {
		t.Fatal(err)
	}
	meter := &bundleChunkCounter{Reader: bytes.NewReader(body.Bytes())}
	z, err := zip.NewReader(meter, meter.Size())
	if err != nil {
		t.Fatal(err)
	}
	var expected int64
	for _, file := range z.File {
		if strings.HasPrefix(file.Name, "chunk/") {
			offset, err := file.DataOffset()
			if err != nil {
				t.Fatal(err)
			}
			n := int64(file.CompressedSize64)
			meter.chunks = append(meter.chunks, [2]int64{offset, offset + n})
			expected += n
		}
	}
	if len(meter.chunks) != 3 {
		t.Fatalf("two layers should share one of three physical Chunks, got %d", len(meter.chunks))
	}
	reader, err := manifestbundle.NewReader(meter, meter.Size())
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	for i := range layers {
		layers[i] = carrier.WithInfo(layers[i], carrier.Info{Format: "bundle", Exact: &carrier.ExactManifest{Reader: reader, Key: keys[i]}})
	}
	meter.read = 0
	refs, err := target.PutDisk(ctx, []sparse.Source{layers[0], layers[1], layers[0]})
	if err != nil || len(refs) != 3 || refs[0] != refs[2] || refs[0] == refs[1] {
		t.Fatalf("ordered selection %v, error %v", refs, err)
	}
	if meter.read != expected {
		t.Fatalf("read %d physical Chunk bytes, want %d", meter.read, expected)
	}
}
