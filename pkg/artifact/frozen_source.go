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

// Borrowers never close a pin. Transparent wrappers retain both the cheap
// declaration and the native provider, including any preparation error.
func (s borrowedMemorySource) BorrowedSource() sparse.Source { return s.Source }
func (s borrowedMemorySource) TarStreamDigest(name string) ([32]byte, bool) {
	if id, ok := s.Source.(tarstream.IdentityProvider); ok {
		return id.TarStreamDigest(name)
	}
	return [32]byte{}, false
}
func (s borrowedMemorySource) PayloadCommitment() (uint64, [32]byte, bool) {
	if id, ok := s.Source.(tarstream.IdentityProvider); ok {
		return id.PayloadCommitment()
	}
	return s.Size(), [32]byte{}, false
}
func (s borrowedMemorySource) PrepareTarStream(ctx context.Context, name string) (*tarstream.Prepared, error) {
	return carrier.Prepare(ctx, name, s.Source)
}

type preparedFrozenSource struct {
	borrowedMemorySource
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
	p.frozenSources[ref.String()] = &preparedFrozenSource{borrowedMemorySource: borrowedMemorySource{source}, provider: carrier.Frozen(source), format: format}
	return ref.String(), nil
}
