package artifact

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/bundle"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/ingest"
	"github.com/kuasar-sandbox/accelerator/pkg/readerr"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/internal/readretry"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
)

// FileFormat identifies the physical format selected by the file magic.
type FileFormat uint8

const (
	FileFormatTarstream FileFormat = iota
	FileFormatManifestBundle
)

var manifestBundleMagic = [4]byte{'P', 'K', 0x03, 0x04}

// OpenedFile is one immutable file:// artifact. For a Manifest Bundle, Stream
// is the selected root Manifest plaintext and ScopedFetcher routes each later
// Manifest as an all-local Bundle layer or an all-remote layer. Close keeps the
// Bundle mmap alive until the selected Stream is released.
type OpenedFile struct {
	fetch.Stream

	format        FileFormat
	resolvedPath  string
	scopedFetcher fetch.Fetcher
	manifestSet   *bundle.ManifestFetcher
	resolver      *bundleSourceResolver
	bundleReader  *bundle.Reader
	rootKey       store.ContentKey
	digestScheme  string
	digest        string

	closeOnce  sync.Once
	closeErr   error
	liveAccess io.Closer
}

func (f *OpenedFile) Format() FileFormat { return f.format }

func (f *OpenedFile) ArtifactCarrier() carrier.Info {
	if f.format == FileFormatManifestBundle {
		return carrier.Info{Format: "bundle", Exact: &carrier.ExactManifest{Reader: f.bundleReader, Key: f.rootKey}}
	}
	return carrier.Info{Format: "local"}
}

// ResolvedPath is the absolute physical carrier path selected for this open.
// It is the path used to open the stream/Bundle, not a later resolution of its
// input alias, and remains fixed if that alias is retargeted.
func (f *OpenedFile) ResolvedPath() string { return f.resolvedPath }

func (f *OpenedFile) ScopedFetcher() fetch.Fetcher { return f.scopedFetcher }

// ManifestFetcher exposes Manifest-level source selection for callers that
// must plan a new Bundle or exact Store upload. It is nil for tarstreams.
func (f *OpenedFile) ManifestFetcher() *bundle.ManifestFetcher { return f.manifestSet }

func (f *OpenedFile) BundleReader() *bundle.Reader { return f.bundleReader }

func (f *OpenedFile) RootManifestKey() (store.ContentKey, bool) {
	return f.rootKey, f.format == FileFormatManifestBundle
}

// Digest implements tarstream.Digester for tarstream callers. Bundle callers
// select identity with RootManifestKey instead.
func (f *OpenedFile) Digest() (string, string) { return f.digestScheme, f.digest }

func (f *OpenedFile) TarStreamDigest(name string) ([32]byte, bool) {
	provider, ok := f.Stream.(tarstream.IdentityProvider)
	if !ok {
		return [32]byte{}, false
	}
	return provider.TarStreamDigest(name)
}

func (f *OpenedFile) PayloadCommitment() (uint64, [32]byte, bool) {
	provider, ok := f.Stream.(tarstream.IdentityProvider)
	if !ok {
		return f.Size(), [32]byte{}, false
	}
	return provider.PayloadCommitment()
}

func (f *OpenedFile) Close() error {
	f.closeOnce.Do(func() {
		if f.Stream != nil {
			f.closeErr = f.Stream.Close()
		}
		if f.resolver != nil {
			f.closeErr = errors.Join(f.closeErr, f.resolver.Close())
		}
		if f.bundleReader != nil {
			f.closeErr = errors.Join(f.closeErr, f.bundleReader.Close())
		}
		if f.liveAccess != nil {
			f.closeErr = errors.Join(f.closeErr, f.liveAccess.Close())
		}
	})
	return f.closeErr
}

// RetainLiveAccess is called during root preparation, before exposing the file
// to readers. The source root then owns its exact private binding resolver.
func (f *OpenedFile) RetainLiveAccess(access io.Closer) {
	if access == nil {
		return
	}
	if f.liveAccess == nil {
		f.liveAccess = access
	} else {
		f.liveAccess = liveAccessClosers{f.liveAccess, access}
	}
}

// OpenFile detects encrypted tarstream, Manifest Bundle, or plaintext
// tarstream from content. A ZIP local-header magic commits to strict Bundle
// parsing; malformed Bundles never fall back to tarstream.
func OpenFile(
	ctx context.Context,
	path string,
	ref manifest.Ref,
	manifestCfg *config.ManifestConfig,
	keyFn ingest.CustomerKeyFunc,
	remote fetch.Fetcher,
	localCodec tarstream.Codec,
	localRequired bool,
) (*OpenedFile, error) {
	return OpenFileWithLocations(ctx, path, ref, manifestCfg, keyFn, remote, nil, localCodec, localRequired)
}

// OpenFileWithLocations is OpenFile with the trusted location map required by
// ordered Bundle and named tarstream refs.
func OpenFileWithLocations(
	ctx context.Context,
	path string,
	ref manifest.Ref,
	manifestCfg *config.ManifestConfig,
	keyFn ingest.CustomerKeyFunc,
	remote fetch.Fetcher,
	locations config.RefLocations,
	localCodec tarstream.Codec,
	localRequired bool,
) (*OpenedFile, error) {
	// Legacy package-level callers supply the same read capabilities separately.
	// Keep their explicit resolver and borrowed fetcher, including with nil cfg.
	s := &ProcessStorage{cfg: manifestCfg, keyFn: keyFn, borrowedFetcher: remote, localCodec: localCodec, localRequired: localRequired}
	return s.openFile(ctx, path, ref, locations, false)
}

func (s *ProcessStorage) openFile(ctx context.Context, path string, ref manifest.Ref, locations config.RefLocations, transient bool, poolForPath ...checkpointPoolForPath) (*OpenedFile, error) {
	if s == nil {
		return nil, readerr.Mark(fmt.Errorf("artifact: process storage is required"), false)
	}
	codec, required, err := s.readCodec(ref.Location != "" && !transient)
	if err != nil {
		return nil, readerr.Mark(err, false)
	}
	opened, err := readretry.Open(ctx, func() (*OpenedFile, error) {
		opened, err := openFileWithLocations(ctx, path, ref, s.cfg, s.keyFn, s.Fetcher(), locations, codec, required, poolForPath...)
		if errors.Is(err, os.ErrNotExist) {
			err = readerr.Mark(err, false)
		}
		return opened, err
	})
	return opened, protectProcessLocalReadError(s.localCodec, "open local artifact", err)
}

func openFileWithLocations(
	ctx context.Context,
	path string,
	ref manifest.Ref,
	manifestCfg *config.ManifestConfig,
	keyFn ingest.CustomerKeyFunc,
	remote fetch.Fetcher,
	locations config.RefLocations,
	localCodec tarstream.Codec,
	localRequired bool,
	poolForPath ...checkpointPoolForPath,
) (*OpenedFile, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if ref.Scheme == "" {
		ref = manifest.Ref{Scheme: manifest.RefSchemeFile, Path: path}
	}
	if ref.Scheme != manifest.RefSchemeFile {
		return nil, readerr.Mark(fmt.Errorf("artifact: file opener requires file:// ref"), false)
	}
	if err := ref.Validate(); err != nil {
		return nil, readerr.Mark(err, false)
	}
	path, err := resolveFileTarget(path, ref, locations)
	if err != nil {
		return nil, err
	}

	var pool *checkpointFilePool
	if len(poolForPath) != 0 && poolForPath[0] != nil {
		// Register the directory pin for the actual physical path that this
		// open will use; resolving the caller's alias twice could pin another file.
		pool, err = poolForPath[0](path)
		if err != nil {
			return nil, err
		}
	}
	var format FileFormat
	var source *checkpointFileReader
	if pool != nil {
		source, err = pool.source(path)
		if err == nil {
			var magic [4]byte
			var n int
			n, err = source.ReadAt(magic[:], 0)
			if err == io.EOF {
				err = nil
			}
			if n == len(magic) && magic == manifestBundleMagic {
				format = FileFormatManifestBundle
			}
		}
	} else {
		format, err = DetectFileFormat(path)
	}
	if err != nil {
		return nil, err
	}
	var opened *OpenedFile
	if format == FileFormatManifestBundle {
		opened, err = openManifestBundle(ctx, path, ref, manifestCfg, keyFn, remote, locations, source)
	} else {
		opened, err = openTarstream(path, ref, localCodec, localRequired, source)
	}
	if ref.Location != "" {
		err = protectProcessLocalReadError(localCodec, "open ref artifact", err)
	}
	return opened, err
}

// resolveFileTarget selects the physical path used by both format detection and
// opening. Named ref-location aliases must remain in the same trusted directory;
// unlocated paths may resolve to any explicitly supplied host location.
func resolveFileTarget(path string, ref manifest.Ref, locations config.RefLocations) (string, error) {
	if ref.Location != "" {
		return resolveLocatedFileTarget(path, ref, locations)
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("artifact: resolve file path: %w", err)
	}
	realTarget, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return "", fmt.Errorf("artifact: resolve file target: %w", err)
	}
	return realTarget, nil
}

// resolveLocatedFileTarget confines named aliases to their trusted directory.
// Unlocated paths are left to the caller's physical-file opening policy.
func resolveLocatedFileTarget(path string, ref manifest.Ref, locations config.RefLocations) (string, error) {
	if ref.Location == "" {
		return path, nil
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("artifact: resolve located path: %w", err)
	}
	expected, err := locations.ResolveFile(ref, "")
	if err != nil {
		return "", readerr.Mark(err, false)
	}
	expected, err = filepath.Abs(expected)
	if err != nil {
		return "", fmt.Errorf("artifact: resolve ref-location path: %w", err)
	}
	if filepath.Clean(absolute) != filepath.Clean(expected) {
		return "", readerr.Mark(fmt.Errorf("artifact: located ref path does not match ref-location %q", ref.Location), false)
	}
	realDirectory, err := filepath.EvalSymlinks(filepath.Dir(absolute))
	if err != nil {
		return "", fmt.Errorf("artifact: resolve ref-location directory: %w", err)
	}
	realTarget, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return "", fmt.Errorf("artifact: resolve located artifact: %w", err)
	}
	if filepath.Clean(filepath.Dir(realTarget)) != filepath.Clean(realDirectory) {
		return "", readerr.Mark(fmt.Errorf("artifact: located alias target escapes ref-location %q", ref.Location), false)
	}
	return realTarget, nil
}

// OpenFile uses the process-fixed customer key and lazy remote Fetcher.
func (s *ProcessStorage) OpenFile(ctx context.Context, path string, ref manifest.Ref) (*OpenedFile, error) {
	return s.openFile(ctx, path, ref, nil, false)
}

// OpenFileWithLocations supplies ordered Bundle refs with trusted named
// location resolution while retaining ProcessStorage ownership.
func (s *ProcessStorage) OpenFileWithLocations(ctx context.Context, path string, ref manifest.Ref, locations config.RefLocations) (*OpenedFile, error) {
	return s.openFile(ctx, path, ref, locations, false)
}

type processLocalReadError struct {
	op  string
	err error
}

func (e *processLocalReadError) Error() string { return e.op + " failed" }
func (e *processLocalReadError) Unwrap() error { return e.err }

// protectProcessLocalReadError preserves errors.Is while preventing paths,
// content identities, and crypto diagnostics from reaching CLI output when a
// local codec is active.
func protectProcessLocalReadError(codec tarstream.Codec, op string, err error) error {
	if codec == nil || err == nil {
		return err
	}
	return &processLocalReadError{op: op, err: err}
}

// DetectFileFormat performs the non-consuming magic check used by snapshot,
// restore, info, merge, and upload paths. Non-ZIP input is delegated to the
// tarstream parser, which distinguishes encrypted and plaintext envelopes.
func DetectFileFormat(path string) (FileFormat, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, fmt.Errorf("artifact: open %s: %w", path, err)
	}
	defer f.Close()
	var magic [4]byte
	n, readErr := io.ReadFull(f, magic[:])
	if readErr != nil && readErr != io.EOF && readErr != io.ErrUnexpectedEOF {
		return 0, fmt.Errorf("artifact: read %s magic: %w", path, readErr)
	}
	if n == len(magic) && magic == manifestBundleMagic {
		return FileFormatManifestBundle, nil
	}
	return FileFormatTarstream, nil
}

func openManifestBundle(ctx context.Context, path string, ref manifest.Ref, cfg *config.ManifestConfig, keyFn ingest.CustomerKeyFunc, remote fetch.Fetcher, locations config.RefLocations, sources ...*checkpointFileReader) (*OpenedFile, error) {
	if ref.DigestScheme != "" && ref.DigestScheme != "manifest" {
		return nil, readerr.Mark(fmt.Errorf("manifest Bundle rejects @%s identity", ref.DigestScheme), false)
	}
	if cfg == nil || keyFn == nil {
		return nil, readerr.Mark(fmt.Errorf("manifest Bundle requires manifest configuration and customer key"), false)
	}
	// path was resolved and location-checked before format detection. Use that
	// same path for the reader, identity, dependent refs, and returned provenance.
	var reader *bundle.Reader
	var err error
	if len(sources) != 0 && sources[0] != nil {
		reader, err = bundle.NewReader(sources[0], sources[0].identity.Size())
	} else {
		reader, err = bundle.Open(path)
	}
	if err != nil {
		return nil, err
	}
	var resolver *bundleSourceResolver
	fail := func(err error) (*OpenedFile, error) {
		if resolver != nil {
			_ = resolver.Close()
		}
		_ = reader.Close()
		return nil, err
	}
	root, err := bundleRootKeyFromResolvedPath(path, ref)
	if err != nil {
		return fail(err)
	}
	if !reader.HasManifest(root) {
		return fail(readerr.Mark(fmt.Errorf("manifest Bundle root %s is absent", manifest.HexKey(root)), false))
	}
	customerKey, err := keyFn()
	if err != nil {
		return fail(readerr.Mark(fmt.Errorf("manifest Bundle customer key: %w", err), false))
	}
	_, decryptor, err := manifestcrypto.New(cfg.Crypto)
	if err != nil {
		clear(customerKey[:])
		return fail(readerr.Mark(err, false))
	}
	if len(reader.Refs()) != 0 {
		resolver = newBundleSourceResolver(filepath.Dir(path), locations, customerKey, decryptor, verificationOptions(cfg))
	}
	local := fetch.NewFetcherWithOptions(customerKey, reader.Getter(), decryptor, verificationOptions(cfg))
	clear(customerKey[:])
	scoped := bundle.NewManifestFetcherWithResolver(reader, local, resolver, remote)
	stream, err := scoped.OpenRootManifest(ctx, root)
	if err != nil {
		return fail(fmt.Errorf("open manifest Bundle root %s: %w", manifest.HexKey(root), err))
	}
	return &OpenedFile{
		Stream: stream, format: FileFormatManifestBundle, resolvedPath: path, scopedFetcher: scoped, manifestSet: scoped,
		resolver: resolver, bundleReader: reader, rootKey: root,
	}, nil
}

// BundleRootKey resolves an explicit @manifest selector or infers the root
// from the symlink-resolved <64hex>.bundle filename.
func BundleRootKey(path string, ref manifest.Ref) (store.ContentKey, error) {
	if ref.DigestScheme == "manifest" {
		return bundleRootKeyFromResolvedPath(path, ref)
	}
	realPath, err := filepath.EvalSymlinks(path)
	if err != nil {
		return store.ContentKey{}, fmt.Errorf("manifest Bundle resolve final filename: %w", err)
	}
	return bundleRootKeyFromResolvedPath(realPath, ref)
}

func bundleRootKeyFromResolvedPath(path string, ref manifest.Ref) (store.ContentKey, error) {
	if ref.DigestScheme == "manifest" {
		key, err := manifest.ParseHexKey(ref.Digest)
		if err != nil {
			return key, readerr.Mark(fmt.Errorf("manifest Bundle selector: %w", err), false)
		}
		return key, nil
	}
	base := filepath.Base(path)
	if filepath.Ext(base) != ".bundle" {
		return store.ContentKey{}, readerr.Mark(fmt.Errorf("manifest Bundle without @manifest selector requires <64hex>.bundle final filename"), false)
	}
	key, err := manifest.ParseHexKey(strings.TrimSuffix(base, ".bundle"))
	if err != nil {
		return key, readerr.Mark(fmt.Errorf("manifest Bundle root from final filename: %w", err), false)
	}
	return key, nil
}

func openTarstream(path string, ref manifest.Ref, codec tarstream.Codec, required bool, sources ...*checkpointFileReader) (*OpenedFile, error) {
	if ref.DigestScheme == "manifest" {
		return nil, readerr.Mark(fmt.Errorf("tarstream rejects @manifest selector"), false)
	}
	options, err := tarReadOptions(ref, codec, required)
	if err != nil {
		return nil, err
	}
	var stream fetch.Stream
	if len(sources) != 0 && sources[0] != nil {
		stream, err = checkpointTarSource(sources[0], options...)
	} else {
		stream, err = fetch.OpenTarStream(path, options...)
	}
	if err != nil {
		return nil, err
	}
	if err := validateTarIdentity(ref, path, stream); err != nil {
		_ = stream.Close()
		return nil, err
	}
	digester, ok := stream.(tarstream.Digester)
	if !ok {
		_ = stream.Close()
		return nil, readerr.Mark(fmt.Errorf("local tarstream has no declared digest"), false)
	}
	scheme, digest := digester.Digest()
	return &OpenedFile{Stream: stream, format: FileFormatTarstream, resolvedPath: path, digestScheme: scheme, digest: digest}, nil
}

func tarReadOptions(ref manifest.Ref, codec tarstream.Codec, required bool) ([]tarstream.ReadOption, error) {
	if required && codec == nil {
		return nil, readerr.Mark(fmt.Errorf("local tarstream: required policy has no codec"), false)
	}
	var options []tarstream.ReadOption
	if codec != nil {
		options = append(options, tarstream.WithCodec(codec, required))
	}
	if ref.Digest != "" {
		options = append(options, tarstream.WithExpectedDigest(ref.DigestScheme, ref.Digest))
	}
	return options, nil
}

func validateTarIdentity(ref manifest.Ref, path string, stream sparse.Source) error {
	digester, ok := stream.(tarstream.Digester)
	if !ok {
		return readerr.Mark(fmt.Errorf("local tarstream: artifact has no declared digest"), false)
	}
	scheme, digest := digester.Digest()
	if scheme != tarstream.DigestScheme && scheme != tarstream.DigestSchemeHMAC {
		return readerr.Mark(fmt.Errorf("local tarstream: artifact digest scheme is incompatible with policy"), false)
	}
	if ref.Digest != "" {
		return nil
	}
	if ref.Location == "" {
		return nil
	}
	base := filepath.Base(path)
	stem := strings.TrimSuffix(base, filepath.Ext(base))
	if digestEqual(stem, digest) {
		return nil
	}
	return readerr.Mark(fmt.Errorf("local tarstream: content name does not match artifact identity"), false)
}

func digestEqual(left, right string) bool {
	return len(left) == len(right) && subtle.ConstantTimeCompare([]byte(left), []byte(right)) == 1
}
