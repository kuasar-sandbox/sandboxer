package artifact

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestbundle "github.com/kuasar-sandbox/accelerator/pkg/manifest/bundle"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
)

func requireCompletePublishedBundle(t *testing.T, path string, cfg *config.ManifestConfig, key [32]byte) {
	t.Helper()
	reader, err := manifestbundle.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	_, decryptor, err := manifestcrypto.New(cfg.Crypto)
	if err != nil {
		t.Fatal(err)
	}
	keys := reader.ManifestKeys()
	if len(keys) == 0 {
		t.Fatal("published Bundle has no Manifest")
	}
	for _, root := range keys {
		if err := reader.FullVerify(t.Context(), root, key, decryptor, manifestbundle.VerifyOptions{ExpectedManifests: keys}); err != nil {
			t.Fatalf("reopened Bundle failed complete verification: %v", err)
		}
	}
}

type bundleReadFailureFileSystem struct {
	locationFileSystem
	readErrors map[string]error
	wrapRead   func(string, locationReadFile) locationReadFile
}

func (f *bundleReadFailureFileSystem) openNoFollow(path string) (locationReadFile, error) {
	file, err := f.locationFileSystem.openNoFollow(path)
	if err != nil {
		return nil, err
	}
	if f.wrapRead != nil {
		file = f.wrapRead(path, file)
	}
	return &bundleReadFailureFile{locationReadFile: file, err: f.readErrors[path]}, nil
}

type bundleReadFailureFile struct {
	locationReadFile
	err error
}

func (f *bundleReadFailureFile) Read(body []byte) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	return f.locationReadFile.Read(body)
}

func (f *bundleReadFailureFile) ReadAt(body []byte, offset int64) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	return f.locationReadFile.ReadAt(body, offset)
}

func TestLocationBundleRetainsSuccessfulReuseAfterWriterError(t *testing.T) {
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	sourceDirectory := t.TempDir()
	sourceTarget := newSourceBundlePublisher(t, cfg, key, sourceDirectory).target.(*singleRootBundleTarget).bundleSourceWriter
	source := newExactBundleFixture(t, sourceTarget, 9)
	base := locationBundleFile{
		source: filepath.Join(sourceDirectory, manifest.HexKey(source.exact.Key)+".bundle"),
		root:   source.exact.Key, verifyRoot: true,
	}
	expected := source.data
	if err := os.WriteFile(base.source, expected, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"close", "canceled", "source unreadable", "target unreadable"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			directory := t.TempDir()
			file := base
			file.destination = filepath.Join(directory, filepath.Base(file.source))
			a, b := locationTestTarget(directory, nil, false), locationTestTarget(directory, nil, false)
			reads := &bundleReadFailureFileSystem{locationFileSystem: osLocationFileSystem{}, readErrors: make(map[string]error)}
			fs := newTrackingLocationFileSystem()
			fs.base = reads
			a.fs = fs
			accepted, closeCalls := false, 0
			fs.wrapCreate = func(_ string, created locationWriteFile) locationWriteFile {
				return &hookedLocationWriteFile{base: created, closeHook: func() error {
					closeCalls++
					if err := created.Close(); err != nil {
						return err
					}
					// The other publisher accepts the complete file before this
					// writer processes its reported Close error.
					if err := b.putBundleFile(t.Context(), file); err != nil {
						t.Fatalf("concurrent reuse: %v", err)
					}
					accepted = true
					switch mode {
					case "canceled":
						cancel()
					case "source unreadable":
						reads.readErrors[file.source] = syscall.EIO
					case "target unreadable":
						reads.readErrors[file.destination] = syscall.EIO
					}
					return errInjectedLocationFailure
				}}
			}
			err := a.putBundleFile(ctx, file)
			if !accepted || closeCalls != 1 {
				t.Fatalf("reuse accepted=%t, writer Close calls=%d", accepted, closeCalls)
			}
			switch mode {
			case "close":
				if err != nil {
					t.Fatalf("complete target did not recover Close error: %v", err)
				}
			case "canceled":
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("cancellation was lost: %v", err)
				}
			default:
				if !errors.Is(err, syscall.EIO) || errors.Is(err, errLocationFinalIncomplete) {
					t.Fatalf("failed read classified as incomplete content: %v", err)
				}
			}
			got, err := os.ReadFile(file.destination)
			if err != nil || !bytes.Equal(got, expected) {
				t.Fatalf("successful reuse lost its file: read=%v", err)
			}
			if err := b.validateBundleCopy(t.Context(), file); err != nil {
				t.Fatalf("successful reuse no longer validates: %v", err)
			}
		})
	}
}

type bundleFinalReadErrorFile struct {
	locationReadFile
	remaining int
	err       error
	completed bool
}

func (f *bundleFinalReadErrorFile) Read(body []byte) (int, error) {
	n, err := f.locationReadFile.Read(body)
	f.remaining -= n
	if n > 0 && f.remaining == 0 && (err == nil || err == io.EOF) {
		f.completed = true
		return n, f.err
	}
	return n, err
}

func TestLocationBundleRetainsSourceErrorWithLateWriteError(t *testing.T) {
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	sourceDirectory := t.TempDir()
	sourceTarget := newSourceBundlePublisher(t, cfg, key, sourceDirectory).target.(*singleRootBundleTarget).bundleSourceWriter
	source := newExactBundleFixture(t, sourceTarget, 11)
	sourcePath := filepath.Join(sourceDirectory, manifest.HexKey(source.exact.Key)+".bundle")
	if err := os.WriteFile(sourcePath, source.data, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		readErr error
	}{
		{name: "source error", readErr: syscall.EIO},
		{name: "output error only"},
		{name: "source EOF", readErr: io.EOF},
	} {
		t.Run(test.name, func(t *testing.T) {
			directory := t.TempDir()
			file := locationBundleFile{
				source: sourcePath, destination: filepath.Join(directory, filepath.Base(sourcePath)),
				root: source.exact.Key, verifyRoot: true,
			}
			target := locationTestTarget(directory, nil, false)
			sourceOpens := 0
			var firstSource *bundleFinalReadErrorFile
			reads := &bundleReadFailureFileSystem{locationFileSystem: osLocationFileSystem{}}
			reads.wrapRead = func(path string, opened locationReadFile) locationReadFile {
				if path == sourcePath {
					sourceOpens++
					if sourceOpens == 1 {
						firstSource = &bundleFinalReadErrorFile{locationReadFile: opened, remaining: len(source.data), err: test.readErr}
						return firstSource
					}
				}
				return opened
			}
			fs := newTrackingLocationFileSystem()
			fs.base = reads
			target.fs = fs
			writeErr := errors.New("late Bundle output write error")
			written, writeFailures := 0, 0
			fs.wrapCreate = func(_ string, created locationWriteFile) locationWriteFile {
				return &hookedLocationWriteFile{base: created, writeHook: func(body []byte) (int, error) {
					n, err := created.Write(body)
					written += n
					if err == nil && written == len(source.data) {
						writeFailures++
						return n, writeErr
					}
					return n, err
				}}
			}
			err := target.putBundleFile(t.Context(), file)
			if firstSource == nil || !firstSource.completed || writeFailures != 1 || sourceOpens != 2 {
				t.Fatalf("final read=%+v, late writes=%d, source opens=%d", firstSource, writeFailures, sourceOpens)
			}
			if test.readErr == syscall.EIO {
				for _, cause := range []error{syscall.EIO, writeErr, errLocationPublicationSource} {
					if !errors.Is(err, cause) {
						t.Fatalf("source/write failure %v was lost after complete validation: %v", cause, err)
					}
				}
				if errors.Is(err, errLocationFinalIncomplete) {
					t.Fatalf("complete Bundle classified as incomplete: %v", err)
				}
			} else if err != nil {
				t.Fatalf("complete target did not recover output error: %v", err)
			}
			actual, err := os.ReadFile(file.destination)
			if err != nil || !bytes.Equal(actual, source.data) {
				t.Fatalf("complete Bundle was lost or changed: %v", err)
			}
			requireCompletePublishedBundle(t, file.destination, cfg, key)
		})
	}
}
