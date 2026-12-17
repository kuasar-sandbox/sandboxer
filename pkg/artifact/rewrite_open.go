package artifact

import (
	"context"
	"errors"
	"path/filepath"
	"slices"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/transfer"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

// A bare memory file can contain any bytes, even an entire Snapshot. Use
// the selected carrier's role and payload boundary before probing an
// untyped stream. A file name alone is not evidence of either role.
func claimsMemorySnapshot(ctx context.Context, stream fetch.Stream) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// Include native memory files saved by legacy Holders as well as the
	// image and overlay carriers that can supply a raw logical stream.
	bareEntries := []string{"memory", string(RoleImage), string(RoleOverlay)}
	// A Live Holder has no tarstream digest, even after localization.
	// A Live publication may also be borrowing it through a frozen view.
	var origin sparse.Source = stream
	if frozen, ok := stream.(*liveFrozenSource); ok {
		origin = frozen.Source
	}
	if provider, ok := origin.(interface{ Metadata() live.Metadata }); ok {
		m := provider.Metadata()
		if err := validateLiveEntry(m); err != nil {
			return false, err
		}
		if m.Size != stream.Size() {
			return false, errors.New("Live memory target size differs from metadata")
		}
		if m.Entry == string(RoleSnapshot) {
			return true, nil
		}
		if m.PayloadSize == m.Size && slices.Contains(bareEntries, m.Entry) {
			return false, nil
		}
	}
	if id, ok := stream.(tarstream.IdentityProvider); ok {
		if _, snapshot := id.TarStreamDigest(string(RoleSnapshot)); snapshot {
			return true, nil
		}
		if n, _, known := id.PayloadCommitment(); known && n == stream.Size() {
			for _, entry := range bareEntries {
				if _, bare := id.TarStreamDigest(entry); bare {
					return false, nil
				}
			}
		}
	}
	return snapshotfile.ClaimsSnapshot(ctx, stream)
}

// open preserves Bundle source selection and gives local tarstreams the same
// pinned-file, full-identity validation used by manifest-ctl transfers.
func (p *publicationRewrite) open(ctx context.Context, raw string, scope publishScope) (fetch.Stream, publishScope, error) {
	// Live uses the frozen-view opener and existing header/selector evidence.
	// Ordinary rewrite's full transfer verification below would add a payload
	// prescan; equivalence requiring it is rejected by the Live proof policy.
	if p.p.live != nil {
		return p.p.open(ctx, raw, scope)
	}
	ref, err := manifest.ParseRef(raw)
	if err != nil {
		return nil, scope, err
	}
	if ref.Scheme != manifest.RefSchemeFile || p.p.frozenSources[raw] != nil {
		return p.p.open(ctx, raw, scope)
	}
	path, err := p.p.locations.ResolveFile(ref, scope.relativeDir)
	if err != nil {
		return nil, scope, err
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return nil, scope, err
	}
	path, err = resolveFileTarget(path, ref, p.p.locations)
	if err != nil {
		return nil, scope, err
	}
	format, err := DetectFileFormat(path)
	if err != nil {
		return nil, scope, err
	}
	if format == FileFormatManifestBundle {
		return p.p.open(ctx, raw, scope)
	}
	codec, required, err := p.p.storage.readCodec(ref.Location != "" && !p.p.transientLocations[ref.Location])
	if err != nil {
		return nil, scope, err
	}
	options, err := tarReadOptions(ref, codec, required)
	if err != nil {
		return nil, scope, err
	}
	opened, err := transfer.OpenTarstream(path, options...)
	if err != nil {
		return nil, scope, protectProcessLocalReadError(codec, "open rewrite tarstream", err)
	}
	if err = validateTarIdentity(ref, path, opened.Source); err == nil {
		err = opened.Verify(ctx)
	}
	if err != nil {
		return nil, scope, errors.Join(protectProcessLocalReadError(codec, "verify rewrite tarstream", err), opened.Close())
	}
	scope.relativeDir = filepath.Dir(path)
	scope.format = "local"
	return opened, scope, nil
}
