package artifact

import (
	"context"
	"errors"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

// WithMode selects the carrier for newly generated directory payloads. Existing
// file artifacts retain their own carrier, and Store uses Manifest/Chunks.
// The returned Publisher shares target ownership; close it or the original once.
func (p *Publisher) WithMode(mode string) (*Publisher, error) {
	if p == nil {
		return nil, errors.New("publish: publisher is not initialized")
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

func (p *Publisher) put(ctx context.Context, role LogicalRole, source sparse.Source, inherited string) (string, error) {
	// Explicit ImageClass Bundle publishers and native Store targets retain their
	// own contracts; only the ordinary directory publisher selects a file carrier.
	if location, ok := p.target.(*locationPublishTarget); ok && p.outputFormat(inherited) == ctl.SnapshotModeBundle {
		writer, err := p.directoryBundleWriter(ctx, location)
		if err != nil {
			return "", err
		}
		return writer.Put(ctx, role, source)
	}
	return p.target.Put(ctx, role, source)
}
