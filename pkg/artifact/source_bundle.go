package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestbundle "github.com/kuasar-sandbox/accelerator/pkg/manifest/bundle"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/ingest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
)

// ValidateSingleRootBundlePublication verifies the Manifest configuration,
// customer-key resolver, and fixed write admission without reading a logical
// source or creating a Bundle. Callers can run it before image scanning or VM
// work, then pass the same admission to NewSingleRootBundlePublisher.
func ValidateSingleRootBundlePublication(cfg *config.ManifestConfig, keyFn ingest.CustomerKeyFunc, admission store.WriteAdmission) error {
	if cfg == nil {
		return errors.New("single-root Bundle: manifest configuration is required")
	}
	if keyFn == nil {
		return errors.New("single-root Bundle: customer key resolver is required")
	}
	key, err := keyFn()
	if err != nil {
		return fmt.Errorf("single-root Bundle customer key: %w", err)
	}
	clear(key[:])
	writer, err := manifestbundle.NewWriter(io.Discard, admission, manifestbundle.WriterOptions{})
	if err != nil {
		return fmt.Errorf("single-root Bundle admission: %w", err)
	}
	if _, err := cfg.NewIngesterWithWriter(keyFn, nil, writer); err != nil {
		return fmt.Errorf("single-root Bundle manifest configuration: %w", err)
	}
	return nil
}

// NewSingleRootBundlePublisher creates a direct image/Sandbox source
// publisher for one named location. Each Publisher accepts exactly one root,
// emits only <manifest-key>.bundle, and never creates an image/sandbox
// tarstream or a semantic alias. admission must have been acquired by the
// caller, normally with cfg.WriteAdmission before expensive build work. The
// publisher borrows immutable, repeatable sources. Exact Bundle members already
// carry their keys. Generated content still needs an identity pass before
// final-path streaming. Neither path stages a file or retains a payload copy.
func NewSingleRootBundlePublisher(
	cfg *config.ManifestConfig,
	keyFn ingest.CustomerKeyFunc,
	admission store.WriteAdmission,
	location string,
	directory string,
	logf func(string, ...any),
) (*Publisher, error) {
	if err := ValidateSingleRootBundlePublication(cfg, keyFn, admission); err != nil {
		return nil, err
	}
	probe := manifest.Ref{Scheme: manifest.RefSchemeFile, Path: "probe.bundle", Location: location}
	if err := probe.Validate(); err != nil {
		return nil, fmt.Errorf("single-root Bundle location: %w", err)
	}
	if !filepath.IsAbs(directory) {
		return nil, fmt.Errorf("single-root Bundle directory must be absolute: %q", directory)
	}
	directory = filepath.Clean(directory)
	locations := config.RefLocations{}
	if location != "" {
		locations[location] = directory
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	writer := &bundleSourceWriter{
		cfg: cfg, keyFn: keyFn, admission: admission,
		location: location, directory: directory, logf: logf,
		retry: defaultLocationRetryPolicy, fs: osLocationFileSystem{},
	}
	return newPublisher(nil, locations, &singleRootBundleTarget{bundleSourceWriter: writer}, logf), nil
}

type bundleSourceWriter struct {
	cfg       *config.ManifestConfig
	keyFn     ingest.CustomerKeyFunc
	admission store.WriteAdmission
	location  string
	directory string
	logf      func(string, ...any)
	retry     locationRetryPolicy
	fs        locationFileSystem
	// beforeCommit is a deterministic pathname-race hook used only by tests.
	beforeCommit func(string)
}

type singleRootBundleTarget struct {
	*bundleSourceWriter
	mu   sync.Mutex
	used bool
}

func (t *singleRootBundleTarget) Put(ctx context.Context, role LogicalRole, source sparse.Source) (refString string, retErr error) {
	t.mu.Lock()
	if t.used {
		t.mu.Unlock()
		return "", errors.New("single-root Bundle publisher already consumed its root")
	}
	t.used = true
	t.mu.Unlock()
	return t.bundleSourceWriter.Put(ctx, role, source)
}

// Each logical object gets one fully verified, single-root Bundle. A graph
// publisher can reuse the writer for dependencies and finally the root.
func (t *bundleSourceWriter) Put(ctx context.Context, role LogicalRole, source sparse.Source) (string, error) {
	refs, err := t.putSources(ctx, role, []sparse.Source{source}, false)
	if err != nil {
		return "", err
	}
	return refs[0], nil
}

// PutDisk uses the established ordered layer-key identity for a disk Bundle.
// Only selected new layers enter the carrier; retained parents remain refs.
func (t *bundleSourceWriter) PutDisk(ctx context.Context, sources []sparse.Source) ([]string, error) {
	return t.putSources(ctx, RoleOverlay, sources, true)
}

// The caller retains ownership of each input until publication completes.
// Copy the precise reader and key once so the two cannot drift apart.
type bundleLayerInput struct {
	raw   sparse.Source
	exact carrier.ExactManifest
}

type bundleSourcePlan struct {
	admission store.WriteAdmission
	cfg       config.ManifestConfig
	keyFn     ingest.CustomerKeyFunc
	basename  string
	expected  []store.ContentKey // unique local Manifest set
	layers    []bundleLayerInput
	keys      []store.ContentKey // ordered, including repetitions
	physical  []byte             // expected ZIP fingerprint, independent of the file name
}

// bundleSourceProvider owns the selected inputs and encoding policy.
// It needs no access to the target directory or the publication protocol.
type bundleSourceProvider struct {
	cfg       config.ManifestConfig
	admission store.WriteAdmission
	keyFn     ingest.CustomerKeyFunc
}

// prepareSources obtains the complete ordered key list from selected
// manifests without reading their bodies. Mixed inputs must still be encoded
// to discover the generated keys.
func (provider bundleSourceProvider) prepareSources(ctx context.Context, sources []sparse.Source, disk bool) (*bundleSourcePlan, error) {
	if len(sources) == 0 {
		return nil, errors.New("source Bundle: empty sources")
	}
	p := &bundleSourcePlan{admission: provider.admission, cfg: provider.cfg, keyFn: provider.keyFn, layers: make([]bundleLayerInput, len(sources))}
	keys := make([]store.ContentKey, len(sources))
	allExact := true
	for i, src := range sources {
		if src == nil {
			return nil, errors.New("source Bundle: nil source")
		}
		exact := carrier.Of(src).Exact
		if exact == nil {
			p.layers[i].raw = src
			allExact = false
			continue
		}
		if exact.Reader == nil || exact.Reader.Admission() != p.admission || !exact.Reader.HasManifest(exact.Key) {
			return nil, fmt.Errorf("source Bundle: invalid exact selection or admission for layer %d", i)
		}
		p.layers[i].exact = *exact
		keys[i] = exact.Key
	}
	if allExact {
		p.keys = keys
	} else if err := p.encode(ctx, io.Discard); err != nil {
		return nil, err
	}
	p.basename = manifest.HexKey(p.keys[0]) + ".bundle"
	if disk {
		graph := sha256.New()
		for _, key := range p.keys {
			_, _ = graph.Write(key[:])
		}
		p.basename = fmt.Sprintf("disk-%x.bundle", graph.Sum(nil))
	}
	seen := make(map[store.ContentKey]bool)
	for _, key := range p.keys {
		if !seen[key] {
			p.expected = append(p.expected, key)
			seen[key] = true
		}
	}
	return p, nil
}

// encode fingerprints the first complete encoding. With exact inputs this
// is the real write, or an independent reference encoding on EEXIST. Physical
// equality is checked against the reopened destination in both cases.
func (p *bundleSourcePlan) encode(ctx context.Context, dst io.Writer) error {
	var physical hash.Hash
	if p.physical == nil {
		physical = sha256.New()
		dst = io.MultiWriter(physical, dst)
	}
	writer, err := manifestbundle.NewWriter(dst, p.admission, manifestbundle.WriterOptions{})
	if err != nil {
		return err
	}
	keys := make([]store.ContentKey, 0, len(p.layers))
	copies := writer.NewCopySession()
	for _, layer := range p.layers {
		if err := ctx.Err(); err != nil {
			return err
		}
		if exact := layer.exact; exact.Reader != nil {
			// Repeated references preserve their positions. Distinct readers
			// must each prove their own complete physical closure.
			if err := copies.CopyManifest(ctx, exact.Key, exact.Reader); err != nil {
				return err
			}
			keys = append(keys, exact.Key)
			continue
		}
		ingester, err := p.cfg.NewIngesterWithWriter(p.keyFn, nil, writer)
		if err != nil {
			return err
		}
		result, err := ingester.Ingest(ctx, carrier.WithLayoutContext(ctx, layer.raw), ingest.IngestOption{})
		if err != nil {
			return err
		}
		keys = append(keys, result.ManifestKey)
	}
	if err := writer.Finalize(keys[0]); err != nil {
		return err
	}
	if p.keys == nil {
		p.keys = keys
	} else if !slices.Equal(p.keys, keys) {
		return fmt.Errorf("%w: source Bundle changed between identity and publication", errLocationPublicationSource)
	}
	if physical != nil {
		p.physical = physical.Sum(nil)
	}
	return ctx.Err()
}

func (p *bundleSourcePlan) preparePhysical(ctx context.Context) error {
	if p.physical != nil {
		return nil
	}
	return p.encode(ctx, io.Discard)
}

func (t *bundleSourceWriter) putSources(ctx context.Context, role LogicalRole, sources []sparse.Source, disk bool) ([]string, error) {
	switch role {
	case RoleImage, RoleOverlay, RoleSandbox, RoleSnapshot:
	default:
		return nil, fmt.Errorf("source Bundle: unsupported role %q", role)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Encoding and final verification use one fixed key and admission.
	key, err := t.keyFn()
	if err != nil {
		return nil, fmt.Errorf("source Bundle customer key: %w", err)
	}
	defer clear(key[:])
	keyFn := func() ([32]byte, error) { return key, nil }
	provider := bundleSourceProvider{cfg: *t.cfg, admission: t.admission, keyFn: keyFn}
	plan, err := provider.prepareSources(ctx, sources, disk)
	if err != nil {
		return nil, fmt.Errorf("source Bundle identify %s: %w", role, err)
	}
	_, decryptor, err := manifestcrypto.New(plan.cfg.Crypto)
	if err != nil {
		return nil, err
	}
	keys := plan.keys
	root := keys[0]
	destination := filepath.Join(t.directory, plan.basename)
	commit := newLocationPublishTarget(t.location, t.directory, nil, false, t.logf)
	commit.retry = t.retry
	if t.fs != nil {
		commit.fs = t.fs
	}
	validate := func(ctx context.Context, file locationReadFile, info os.FileInfo) (retErr error) {
		if !info.Mode().IsRegular() {
			return errLocationFinalNonRegular
		}
		reader, err := openLocationBundleForValidation(file, info.Size())
		if err != nil {
			return err
		}
		defer func() { retErr = errors.Join(retErr, reader.Close()) }()
		if len(reader.Refs()) != 0 {
			return fmt.Errorf("%w: source Bundle contains external refs", errLocationFinalMismatch)
		}
		if reader.Admission() != plan.admission {
			return fmt.Errorf("%w: recorded Bundle admission differs", errLocationFinalMismatch)
		}
		if len(plan.physical) != sha256.Size {
			return errors.New("source Bundle expected physical digest is unavailable")
		}
		if err := reader.FullVerify(ctx, root, key, decryptor, manifestbundle.VerifyOptions{ExpectedManifests: plan.expected}); err != nil {
			return classifyLocationContentError(err)
		}
		actual := sha256.New()
		if _, err := copyLocationFile(ctx, actual, io.NewSectionReader(file, 0, info.Size())); err != nil {
			return err
		}
		if !bytes.Equal(actual.Sum(nil), plan.physical) {
			return fmt.Errorf("%w: physical Bundle bytes differ", errLocationFinalMismatch)
		}
		return nil
	}
	if err := ensurePublishDirectory(t.directory); err != nil {
		return nil, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		created, err := commit.fs.createExclusive(destination)
		if os.IsExist(err) {
			// A previous writer's ZIP must match our exact encoding. Compute
			// the reference once, outside the bounded validation retry loop.
			if err := plan.preparePhysical(ctx); err != nil {
				return nil, fmt.Errorf("source Bundle verify existing %s: %w", role, err)
			}
			err = t.reuseFinal(ctx, commit, destination, validate)
			if errors.Is(err, errLocationFinalVanished) {
				continue
			}
			if err != nil {
				return nil, err
			}
			break
		}
		if err != nil {
			return nil, fmt.Errorf("source Bundle create final: %w", err)
		}
		err = commit.commitFreshLocationFile(ctx, created, destination, func(dst locationWriteFile) error {
			if err := plan.encode(ctx, dst); err != nil {
				return fmt.Errorf("source Bundle write final: %w", err)
			}
			if t.beforeCommit != nil {
				t.beforeCommit(destination)
			}
			return ctx.Err()
		}, validate)
		if err != nil {
			return nil, fmt.Errorf("source Bundle commit %s: %w", role, err)
		}
		break
	}
	refs := make([]string, len(keys))
	for i, key := range keys {
		ref := manifest.Ref{Scheme: manifest.RefSchemeFile, Path: plan.basename, DigestScheme: "manifest", Digest: manifest.HexKey(key), Location: t.location}
		if err := ref.Validate(); err != nil {
			return nil, err
		}
		refs[i] = ref.String()
	}
	t.logf("publish: %s -> %s (%d selected Bundle layers)", role, plan.basename, len(keys))
	return refs, nil
}

// reuseFinal waits for a concurrent direct writer to finish. Every read pins
// the opened inode; ownership is checked again after validating its content.
func (t *bundleSourceWriter) reuseFinal(
	ctx context.Context, target *locationPublishTarget, path string,
	validate func(context.Context, locationReadFile, os.FileInfo) error,
) error {
	check := func() (retErr error) {
		file, err := target.fs.openNoFollow(path)
		if err != nil {
			return err
		}
		defer func() { retErr = errors.Join(retErr, file.Close()) }()
		info, err := file.Stat()
		if err != nil {
			return err
		}
		if err := validate(ctx, file, info); err != nil {
			return err
		}
		current, err := target.fs.lstat(path)
		if err != nil {
			return err
		}
		if !os.SameFile(info, current) {
			return errLocationFinalVanished
		}
		return nil
	}
	started := time.Now()
	delay := max(t.retry.initial, time.Millisecond)
	maximum := max(t.retry.maximum, delay)
	window := max(t.retry.window, delay)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := check()
		if err == nil {
			return nil
		}
		if os.IsNotExist(err) || errors.Is(err, errLocationFinalVanished) {
			return errors.Join(errLocationFinalVanished, err)
		}
		if errors.Is(err, errLocationFinalNonRegular) || !isRetryableLocationMismatch(err) {
			return fmt.Errorf("validate existing content-addressed final: %w", err)
		}
		remaining := window - time.Since(started)
		if remaining <= 0 {
			return stableInvalidLocationFinal(err)
		}
		timer := time.NewTimer(min(delay, remaining))
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return ctx.Err()
		case <-timer.C:
		}
		delay = min(delay*2, maximum)
	}
}

func (*bundleSourceWriter) Close() error { return nil }

// NewBundleGraphPublisher streams each newly selected graph component into a
// final Bundle. Dependencies are rewritten bottom-up; no graph carrier is staged.
func NewBundleGraphPublisher(storage *ProcessStorage, cfg *config.ManifestConfig, keyFn ingest.CustomerKeyFunc, admission store.WriteAdmission, location, directory string, locations config.RefLocations, logf func(string, ...any)) (*Publisher, error) {
	single, err := NewSingleRootBundlePublisher(cfg, keyFn, admission, location, directory, logf)
	if err != nil {
		return nil, err
	}
	return newPublisher(storage, locations, single.target.(*singleRootBundleTarget).bundleSourceWriter, logf), nil
}
