package artifact

import (
	"context"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
)

func borrowSource(source sparse.Source) *carrier.OwnedStream {
	return carrier.WithOwner(source, nil)
}

type preparedFrozenSource struct {
	*carrier.OwnedStream
	provider carrier.TarStreamProvider
	format   string
}

func (s *preparedFrozenSource) PrepareTarStream(ctx context.Context, name string) (*tarstream.Prepared, error) {
	return s.provider.PrepareTarStream(ctx, name)
}

// registerFrozenSource makes a logical view available to the graph planner.
// The location exists only inside this operation, is never a filesystem
// directory, and is always rewritten before any public root is emitted.
func (p *Publisher) registerFrozenSource(ctx context.Context, role LogicalRole, source sparse.Source, inherited ...string) (string, error) {
	payload, err := locationPayloadName(role)
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if source == nil {
		return "", tarstream.ErrInvalidDigest
	}
	format := ""
	if len(inherited) != 0 {
		format = inherited[0]
	}
	// A private handle is never a portable identity. Delay preparation until
	// after replacement, reduction and the final output format are decided.
	handle := diffstore.NewDiffID() + diffstore.NewDiffID()
	location := "frozen-" + diffstore.NewDiffID()
	ref := manifest.Ref{Scheme: manifest.RefSchemeFile, Path: handle + "." + payload, DigestScheme: "digest", Digest: handle, Location: location}
	if err := ref.Validate(); err != nil {
		return "", err
	}
	if p.transientLocations == nil {
		p.transientLocations = make(map[string]bool)
	}
	if p.frozenSources == nil {
		p.frozenSources = make(map[string]fetch.Stream)
	}
	p.transientLocations[location] = true
	p.frozenSources[ref.String()] = &preparedFrozenSource{OwnedStream: borrowSource(source), provider: carrier.Frozen(source), format: format}
	return ref.String(), nil
}
