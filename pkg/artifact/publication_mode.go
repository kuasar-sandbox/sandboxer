package artifact

import (
	"context"
	"errors"

	manifestbundle "github.com/kuasar-sandbox/accelerator/pkg/manifest/bundle"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

// WithMode selects the carrier for newly generated directory payloads. Existing
// file artifacts retain their own carrier, and Store uses Manifest/Chunks.
// The returned Publisher shares target ownership; close it or the original once.
func (p *Publisher) WithMode(mode string) (*Publisher, error) {
	if p == nil {
		return nil, errors.New("publish: publisher is not initialized")
	}
	if _, live := p.target.(*livePublishTarget); live && mode != "" {
		return nil, errors.New("Live publication does not select a destination carrier mode")
	}
	normalized, err := (ctl.Request{Mode: mode}).SnapshotMode()
	if err != nil {
		return nil, err
	}
	op := *p
	op.mode = normalized
	// A new encoding policy cannot reuse references cached by another policy.
	op.diskMemo, op.memoryMemo = nil, nil
	return &op, nil
}

// An empty source format denotes generated payload or a Store source without a
// file carrier. File formats come from the selected reader, never the root S.
func (p *Publisher) outputFormat(inherited string) string {
	if inherited != "" {
		return inherited
	}
	if p.mode == ctl.SnapshotModeBundle {
		return ctl.SnapshotModeBundle
	}
	return ctl.SnapshotModeLocal
}

func (p *Publisher) directoryBundleWriter(ctx context.Context, location *locationPublishTarget) (*bundleSourceWriter, error) {
	cfg := p.storage.ManifestConfig()
	if cfg == nil {
		return nil, errors.New("publish Bundle: manifest configuration is required")
	}
	admission, err := cfg.WriteAdmission(ctx)
	if err != nil {
		return nil, err
	}
	key := p.storage.CustomerKeyFunc()
	if err := ValidateSingleRootBundlePublication(cfg, key, admission); err != nil {
		return nil, err
	}
	return &bundleSourceWriter{cfg: cfg, keyFn: key, admission: admission,
		location: location.location, directory: location.directory, logf: location.logf,
		retry: location.retry, fs: location.fs}, nil
}

func (p *Publisher) put(ctx context.Context, role LogicalRole, source sparse.Source, inherited string, identities ...liveIdentity) (string, error) {
	if p.live != nil {
		id := liveSourceIdentity(source)
		if len(identities) != 0 {
			id = identities[0]
		}
		return p.live.put(ctx, role, source, id)
	}
	if inherited == "" {
		inherited = carrier.Of(source).Format
	}
	if target, ok := p.target.(endedSandboxSink); ok && role != RoleSandbox && inherited != "" {
		return target.inherited.put(ctx, role, source, inherited)
	}
	if target, ok := p.target.(*manifestPublishTarget); ok {
		if exact := carrier.Of(source).Exact; exact != nil {
			cfg := p.storage.ManifestConfig()
			if cfg == nil {
				// Already-open sources may be borrowed by storage with only a
				// key resolver; the Store constructor supplies its own config.
				cfg = target.cfg
			}
			_, decryptor, err := manifestcrypto.New(cfg.Crypto)
			if err != nil {
				return "", err
			}
			return target.PutBundle(ctx, bundlePublishPlan{role: role, root: exact.Key, exactRoot: manifestbundle.ExactManifest{Key: exact.Key, Reader: exact.Reader}, keyFn: p.storage.CustomerKeyFunc(), decryptor: decryptor})
		}
	}
	// Explicit ImageClass Bundle publishers and native Store targets retain their
	// own contracts; only the ordinary directory publisher selects a file carrier.
	if location, ok := p.target.(*locationPublishTarget); ok && p.outputFormat(inherited) == ctl.SnapshotModeBundle {
		writer, err := p.bundleWriterForSource(ctx, location, source)
		if err != nil {
			return "", err
		}
		return writer.Put(ctx, role, source)
	}
	if location, ok := p.target.(*locationPublishTarget); ok {
		name, err := locationPayloadName(role)
		if err != nil {
			return "", err
		}
		prepared, err := carrier.PrepareForWrite(ctx, name, source)
		if err != nil {
			return "", err
		}
		return location.putPrepared(ctx, role, prepared)
	}
	return p.target.Put(ctx, role, source)
}

// PublishLayer publishes one validated immutable leaf. The caller owns source
// and its selected carrier; metadata-only views retain that carrier's format.
// It does not traverse references or create a logical root/report.
func (p *Publisher) PublishLayer(ctx context.Context, role LogicalRole, source sparse.Source) (string, error) {
	if p == nil || p.target == nil || source == nil {
		return "", errors.New("publish layer requires a publisher and source")
	}
	switch role {
	case RoleOverlay, RoleImage, RoleSnapshot:
	default:
		return "", errors.New("publish layer requires an image, disk or memory leaf")
	}
	return p.put(ctx, role, source, carrier.Of(source).Format)
}

func (p *Publisher) bundleWriterForSource(ctx context.Context, location *locationPublishTarget, source sparse.Source) (*bundleSourceWriter, error) {
	if exact := carrier.Of(source).Exact; exact != nil {
		if p.storage.ManifestConfig() == nil || p.storage.CustomerKeyFunc() == nil {
			return nil, errors.New("copy Bundle requires source verification credentials")
		}
		return &bundleSourceWriter{cfg: p.storage.ManifestConfig(), keyFn: p.storage.CustomerKeyFunc(), admission: exact.Reader.Admission(), location: location.location, directory: location.directory, logf: location.logf, retry: location.retry, fs: location.fs}, nil
	}
	return p.directoryBundleWriter(ctx, location)
}
