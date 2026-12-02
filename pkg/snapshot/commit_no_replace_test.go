package snapshot

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestbundle "github.com/kuasar-sandbox/accelerator/pkg/manifest/bundle"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/chunker"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"golang.org/x/sys/unix"
)

// stubUnsupportedRename simulates a filesystem (NFSv3, SFS Turbo, ...) that
// rejects RENAME_NOREPLACE with EINVAL while every other operation keeps
// working, so the link fallback is exercised through real syscalls.
func stubUnsupportedRename(t testing.TB) {
	t.Helper()
	previous := renameNoReplace
	renameNoReplace = func(int, string, int, string, uint) error { return unix.EINVAL }
	t.Cleanup(func() { renameNoReplace = previous })
}

func writeCommitProbe(t testing.TB, dir string) (tmp, final string) {
	t.Helper()
	tmp = filepath.Join(dir, "probe.tmp")
	final = filepath.Join(dir, "probe.final")
	if err := os.WriteFile(tmp, []byte("probe"), 0o644); err != nil {
		t.Fatal(err)
	}
	return tmp, final
}

func TestCommitNoReplaceRenamesLocally(t *testing.T) {
	tmp, final := writeCommitProbe(t, t.TempDir())
	if err := commitNoReplace(nil, tmp, final); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if _, err := os.Stat(final); err != nil {
		t.Fatalf("final: %v", err)
	}
	if _, err := os.Lstat(tmp); !os.IsNotExist(err) {
		t.Fatalf("temporary still present: %v", err)
	}
}

func TestCommitNoReplaceExistingFinalReturnsEEXIST(t *testing.T) {
	tmp, final := writeCommitProbe(t, t.TempDir())
	if err := os.WriteFile(final, []byte("winner"), 0o644); err != nil {
		t.Fatal(err)
	}
	err := commitNoReplace(nil, tmp, final)
	if err != unix.EEXIST {
		t.Fatalf("err = %v, want EEXIST", err)
	}
	if _, err := os.Lstat(tmp); err != nil {
		t.Fatalf("caller-owned temporary must survive EEXIST: %v", err)
	}
	if data, err := os.ReadFile(final); err != nil || string(data) != "winner" {
		t.Fatalf("existing final replaced: %q %v", data, err)
	}
}

func TestCommitNoReplaceLinkFallbackCommits(t *testing.T) {
	stubUnsupportedRename(t)
	tmp, final := writeCommitProbe(t, t.TempDir())
	if err := commitNoReplace(nil, tmp, final); err != nil {
		t.Fatalf("commit: %v", err)
	}
	data, err := os.ReadFile(final)
	if err != nil {
		t.Fatalf("final: %v", err)
	}
	if string(data) != "probe" {
		t.Fatalf("final content = %q", data)
	}
	if _, err := os.Lstat(tmp); !os.IsNotExist(err) {
		t.Fatalf("temporary still present: %v", err)
	}
}

func TestCommitNoReplaceLinkFallbackKeepsNoReplace(t *testing.T) {
	stubUnsupportedRename(t)
	tmp, final := writeCommitProbe(t, t.TempDir())
	if err := os.WriteFile(final, []byte("winner"), 0o644); err != nil {
		t.Fatal(err)
	}
	err := commitNoReplace(nil, tmp, final)
	if err != unix.EEXIST {
		t.Fatalf("err = %v, want EEXIST", err)
	}
	if data, err := os.ReadFile(final); err != nil || string(data) != "winner" {
		t.Fatalf("existing final replaced: %q %v", data, err)
	}
	if _, err := os.Lstat(tmp); err != nil {
		t.Fatalf("caller-owned temporary must survive EEXIST: %v", err)
	}
}

func TestCommitNoReplaceLinkFailurePreservesErrnos(t *testing.T) {
	stubUnsupportedRename(t)
	previousLink := linkNoReplace
	linkNoReplace = func(string, string) error { return unix.EPERM }
	t.Cleanup(func() { linkNoReplace = previousLink })

	tmp, final := writeCommitProbe(t, t.TempDir())
	err := commitNoReplace(nil, tmp, final)
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, unix.EINVAL) || !errors.Is(err, unix.EPERM) {
		t.Fatalf("err = %v, want both EINVAL and EPERM", err)
	}
}

// FileSink artifacts on a shared output directory must keep the commit,
// reuse-validation and no-replace contract when renameat2 flags are missing.
func TestFileSinkArtifactCommitOverLinkFallback(t *testing.T) {
	stubUnsupportedRename(t)
	dir := t.TempDir()
	sink := NewFileSink(dir, "sandbox-a", nil, false, nil)

	firstRef, firstPath, err := sink.AbsorbOverlay(context.Background(), bytes.NewReader(bytes.Repeat([]byte{0x11}, 8192)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Dir(firstPath) != dir {
		t.Fatalf("artifact path = %q", firstPath)
	}

	// A second identical artifact commit hits EEXIST through the fallback and
	// must validate and reuse the existing final instead of failing.
	secondRef, secondPath, err := sink.AbsorbOverlay(context.Background(), bytes.NewReader(bytes.Repeat([]byte{0x11}, 8192)), nil)
	if err != nil {
		t.Fatalf("reuse: %v", err)
	}
	if firstRef != secondRef || firstPath != secondPath {
		t.Fatalf("reuse changed the artifact: %q -> %q", firstPath, secondPath)
	}
}

// BundleSink commits (workspace export path, #506) must complete on a
// filesystem without renameat2 flag support, and a concurrent identical
// Bundle must validate and reuse the published final.
func TestBundleSinkCommitDiskOverLinkFallback(t *testing.T) {
	stubUnsupportedRename(t)
	dir := t.TempDir()

	build := func() string {
		t.Helper()
		customerKey := [32]byte{0x41, 0x42, 0x43}
		cfg := &manifest.Config{
			Chunker: chunker.Config{Mode: "fixed", Fixed: chunker.FixedConfig{Size: "4KiB"}},
			Crypto:  manifestcrypto.Config{Chunk: "aes", Manifest: "aes"},
		}
		sink, err := NewBundleSink(context.Background(), dir, "sandbox-a", cfg,
			func() ([32]byte, error) { return customerKey, nil }, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = sink.Close() })
		first, _, err := sink.AbsorbOverlay(context.Background(), bytes.NewReader(bytes.Repeat([]byte{0x22}, 8192)), nil)
		if err != nil {
			t.Fatal(err)
		}
		second, _, err := sink.AbsorbOverlay(context.Background(), bytes.NewReader(bytes.Repeat([]byte{0x33}, 4096)), nil)
		if err != nil {
			t.Fatal(err)
		}
		path, err := sink.CommitDisk(context.Background(), []string{first, second})
		if err != nil {
			t.Fatalf("CommitDisk: %v", err)
		}
		return path
	}

	firstPath := build()
	if filepath.Dir(firstPath) != dir {
		t.Fatalf("Bundle path = %q", firstPath)
	}
	if _, err := manifestbundle.Open(firstPath); err != nil {
		t.Fatalf("published Bundle: %v", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	// The second commit publishes byte-identical content under the same
	// graph-derived name: link returns EEXIST and validateExisting reuses it.
	secondPath := build()
	if firstPath != secondPath {
		t.Fatalf("reuse changed the Bundle: %q -> %q", firstPath, secondPath)
	}
	after, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(entries) {
		t.Fatalf("reuse left residue: %d entries before, %d after", len(entries), len(after))
	}
}
