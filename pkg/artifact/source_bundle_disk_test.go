package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestbundle "github.com/kuasar-sandbox/accelerator/pkg/manifest/bundle"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
)

func TestDiskBundlePreservesOrderedLayersAndDuplicateSelectors(t *testing.T) {
	ctx := context.Background()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalRequired)
	directory := t.TempDir()
	writer := newSourceBundlePublisher(t, cfg, key, directory).target.(*singleRootBundleTarget).bundleSourceWriter
	fs := newTrackingLocationFileSystem()
	writer.fs = fs
	keyCalls := 0
	writer.keyFn = func() ([32]byte, error) {
		keyCalls++
		return key, nil
	}
	first := bytes.Repeat([]byte{0x21}, 8192)
	second := bytes.Repeat([]byte{0x43}, 8192)
	secondSource := &bundleAuditSource{Source: publishSource(t, second), directory: directory}
	refs, err := writer.PutDisk(ctx, []sparse.Source{publishSource(t, first), secondSource, publishSource(t, first)})
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 3 || refs[0] != refs[2] || refs[0] == refs[1] {
		t.Fatalf("ordered layer refs = %v", refs)
	}
	if keyCalls != 1 || secondSource.pass != 2 || fs.creates.Load() != 1 {
		t.Fatalf("keyCalls=%d passes=%d creates=%d", keyCalls, secondSource.pass, fs.creates.Load())
	}
	graph := sha256.New()
	parsed := make([]manifest.Ref, len(refs))
	keys := make([]store.ContentKey, len(refs))
	for i, raw := range refs {
		parsed[i], err = manifest.ParseRef(raw)
		if err != nil {
			t.Fatal(err)
		}
		keys[i], err = manifest.ParseHexKey(parsed[i].Digest)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = graph.Write(keys[i][:])
	}
	basename := fmt.Sprintf("disk-%x.bundle", graph.Sum(nil))
	for _, ref := range parsed {
		if ref.Path != basename || ref.Location != "release" || ref.DigestScheme != "manifest" {
			t.Fatalf("layer ref = %#v, want %s in release", ref, basename)
		}
	}
	entries, err := os.ReadDir(directory)
	if err != nil || len(entries) != 1 || entries[0].Name() != basename {
		t.Fatalf("outputs = %v, err=%v", entries, err)
	}
	path := filepath.Join(directory, basename)
	reader, err := manifestbundle.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if len(reader.ManifestKeys()) != 2 || len(reader.Refs()) != 0 || reader.Admission() != writer.admission {
		t.Fatalf("Bundle metadata: manifests=%v refs=%v admission=%+v", reader.ManifestKeys(), reader.Refs(), reader.Admission())
	}
	_, decryptor, err := manifestcrypto.New(cfg.Crypto)
	if err != nil {
		t.Fatal(err)
	}
	if err := reader.FullVerify(ctx, keys[0], key, decryptor, manifestbundle.VerifyOptions{ExpectedManifests: keys[:2]}); err != nil {
		t.Fatal(err)
	}
	storage, err := NewProcessStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	for i, expected := range [][]byte{first, second, first} {
		opened, err := storage.OpenFileWithLocations(ctx, path, parsed[i], config.RefLocations{"release": directory})
		if err != nil {
			t.Fatal(err)
		}
		body := make([]byte, len(expected))
		n, readErr := opened.ReadAt(ctx, body, 0)
		closeErr := opened.Close()
		if readErr != nil && !errors.Is(readErr, io.EOF) || closeErr != nil || n != len(body) || !bytes.Equal(body, expected) {
			t.Fatalf("layer %d: read=%d err=%v close=%v contentMatches=%v", i, n, readErr, closeErr, bytes.Equal(body, expected))
		}
	}
}

func TestDiskBundleConcurrentWritersWaitForCompleteFinal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	directory := t.TempDir()
	a := newSourceBundlePublisher(t, cfg, key, directory).target.(*singleRootBundleTarget).bundleSourceWriter
	b := newSourceBundlePublisher(t, cfg, key, directory).target.(*singleRootBundleTarget).bundleSourceWriter
	a.retry = locationRetryPolicy{window: 5 * time.Second, initial: time.Millisecond, maximum: 10 * time.Millisecond}
	b.retry = a.retry
	started := make(chan struct{})
	release := make(chan struct{})
	releaseWriter := sync.OnceFunc(func() { close(release) })
	defer releaseWriter()
	aFS := newTrackingLocationFileSystem()
	aFS.wrapCreate = func(_ string, file locationWriteFile) locationWriteFile {
		return &blockingLocationWriteFile{base: file, started: started, release: release}
	}
	a.fs = aFS
	bFS := newTrackingLocationFileSystem()
	retried := make(chan struct{})
	var retriedOnce sync.Once
	bFS.onOpen = func(count int32) {
		if count >= 2 {
			retriedOnce.Do(func() { close(retried) })
		}
	}
	b.fs = bFS
	sources := func() []sparse.Source {
		return []sparse.Source{
			publishSource(t, bytes.Repeat([]byte{0x31}, 8192)),
			publishSource(t, bytes.Repeat([]byte{0x52}, 8192)),
		}
	}
	aSources, bSources := sources(), sources()
	type result struct {
		refs []string
		err  error
	}
	aResult, bResult := make(chan result, 1), make(chan result, 1)
	go func() {
		refs, err := a.PutDisk(ctx, aSources)
		aResult <- result{refs: refs, err: err}
	}()
	select {
	case <-started:
	case got := <-aResult:
		t.Fatalf("first writer stopped before writing final: %+v", got)
	case <-ctx.Done():
		t.Fatal("first writer did not expose its in-progress final")
	}
	go func() {
		refs, err := b.PutDisk(ctx, bSources)
		bResult <- result{refs: refs, err: err}
	}()
	select {
	case <-retried:
	case got := <-bResult:
		t.Fatalf("second writer stopped without waiting for complete Bundle: %+v", got)
	case <-ctx.Done():
		t.Fatal("second writer did not retry the in-progress final")
	}
	releaseWriter()
	first, second := <-aResult, <-bResult
	if first.err != nil || second.err != nil || len(first.refs) != 2 || !slices.Equal(first.refs, second.refs) {
		t.Fatalf("concurrent publication: first=%+v second=%+v", first, second)
	}
	if aFS.creates.Load() != 1 || bFS.creates.Load() != 0 || bFS.written.Load() != 0 {
		t.Fatalf("duplicate target writes: first creates=%d second creates=%d writes=%d", aFS.creates.Load(), bFS.creates.Load(), bFS.written.Load())
	}
	entries, err := os.ReadDir(directory)
	if err != nil || len(entries) != 1 {
		t.Fatalf("concurrent outputs = %v, err=%v", entries, err)
	}
}

func TestDiskBundleNonRootSecondPassFailureCleansFinal(t *testing.T) {
	for _, mode := range []string{"changed source", "read error"} {
		t.Run(mode, func(t *testing.T) {
			cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
			directory := t.TempDir()
			writer := newSourceBundlePublisher(t, cfg, key, directory).target.(*singleRootBundleTarget).bundleSourceWriter
			second := &bundleAuditSource{
				Source: publishSource(t, bytes.Repeat([]byte{0x73}, 8192)), directory: directory,
				mutate: mode == "changed source",
			}
			failure := errors.New("non-root second pass read failed")
			if mode == "read error" {
				second.failure = failure
			}
			refs, err := writer.PutDisk(context.Background(), []sparse.Source{
				publishSource(t, bytes.Repeat([]byte{0x25}, 8192)), second,
			})
			if err == nil || len(refs) != 0 {
				t.Fatalf("refs=%v err=%v", refs, err)
			}
			if mode == "read error" && !errors.Is(err, failure) {
				t.Fatalf("source error lost: %v", err)
			}
			if mode == "changed source" && !strings.Contains(err.Error(), "changed between identity and publication") {
				t.Fatalf("non-root identity change not reported: %v", err)
			}
			entries, readErr := os.ReadDir(directory)
			if readErr != nil || len(entries) != 0 {
				t.Fatalf("incomplete final remains: %v, err=%v", entries, readErr)
			}
		})
	}
}

func TestDiskBundleRejectsExistingFinalMissingNonRootManifest(t *testing.T) {
	ctx := context.Background()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	directory := t.TempDir()
	writer := newSourceBundlePublisher(t, cfg, key, directory).target.(*singleRootBundleTarget).bundleSourceWriter
	first := publishSource(t, bytes.Repeat([]byte{0x14}, 8192))
	second := publishSource(t, bytes.Repeat([]byte{0x35}, 8192))
	refs, err := writer.PutDisk(ctx, []sparse.Source{first, second})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := manifest.ParseRef(refs[0])
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, ref.Path)
	// A valid single-root carrier with the same root still cannot satisfy a
	// disk publication that requires the second selected Manifest.
	partialDir := t.TempDir()
	partial := newSourceBundlePublisher(t, cfg, key, partialDir)
	root, err := partial.target.Put(ctx, RoleOverlay, first)
	if err != nil {
		t.Fatal(err)
	}
	rootRef, err := manifest.ParseRef(root)
	if err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(partialDir, rootRef.Path))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	writer.retry = locationRetryPolicy{window: 20 * time.Millisecond, initial: time.Millisecond, maximum: 2 * time.Millisecond}
	refs, err = writer.PutDisk(ctx, []sparse.Source{first, second})
	if err == nil || len(refs) != 0 {
		t.Fatalf("missing Manifest accepted: refs=%v err=%v", refs, err)
	}
	after, statErr := os.Stat(path)
	retained, readErr := os.ReadFile(path)
	if statErr != nil || readErr != nil || !os.SameFile(before, after) || !bytes.Equal(body, retained) {
		t.Fatalf("invalid existing final was changed: stat=%v read=%v", statErr, readErr)
	}
}
