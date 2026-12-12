package artifact

import (
	"context"
	"encoding/hex"
	"errors"
	"io"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
)

// preparedFrozenSource borrows a pinned immutable source. The identity pass
// retains only its digest, not encoded bytes. Closing a reader cannot release
// the version: the operation's owner closes it after all consumers finish.
type preparedFrozenSource struct {
	sparse.Source
	payload   string
	digest    [32]byte
	hasDigest bool
	format    string
}

func (*preparedFrozenSource) Close() error { return nil }
func (s *preparedFrozenSource) TarStreamDigest(name string) ([32]byte, bool) {
	return s.digest, s.hasDigest && name == s.payload
}
func (s *preparedFrozenSource) PayloadCommitment() (uint64, [32]byte, bool) {
	if identity, ok := s.Source.(tarstream.IdentityProvider); ok {
		return identity.PayloadCommitment()
	}
	return s.Size(), [32]byte{}, false
}

// registerFrozenSource makes a logical view available to the graph planner.
// The location exists only inside this operation, is never a filesystem
// directory, and is always rewritten before any public root is emitted.
func (p *Publisher) registerFrozenSource(ctx context.Context, role LogicalRole, source sparse.Source, inherited ...string) (string, error) {
	payload, err := locationPayloadName(role)
	if err != nil {
		return "", err
	}
	var digest [32]byte
	known := false
	if identity, ok := source.(tarstream.IdentityProvider); ok {
		digest, known = identity.TarStreamDigest(payload)
	}
	format := ""
	if len(inherited) != 0 {
		format = inherited[0]
	}
	_, needsTarIdentity := p.target.(*locationPublishTarget)
	needsTarIdentity = needsTarIdentity && p.outputFormat(format) == "local"
	if !known && needsTarIdentity {
		digest, err = plainCarrierDigest(ctx, payload, source)
		if err != nil {
			return "", err
		}
		known = true
	}
	// The private graph address is an operation-local handle. Only a tarstream
	// target needs a plaintext digest at this point; Store and Bundle ingesters
	// compute their own identities and must not incur a tarstream pre-read.
	handle := hex.EncodeToString(digest[:])
	if !known {
		handle = diffstore.NewDiffID() + diffstore.NewDiffID()
	}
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
	p.frozenSources[ref.String()] = &preparedFrozenSource{Source: source, payload: payload, digest: digest, hasDigest: known, format: format}
	return ref.String(), nil
}

// A carrier's keyed filename depends only on its canonical plaintext digest.
// Encoding encrypted records for the discard pass would waste the ciphertext.
func plainCarrierDigest(ctx context.Context, payload string, source sparse.Source) ([32]byte, error) {
	var digest [32]byte
	_, encoded, err := tarstream.WriteTo(ctx, io.Discard, payload, source)
	if err != nil {
		return digest, err
	}
	decoded, err := hex.DecodeString(encoded)
	if err != nil || len(decoded) != len(digest) {
		return digest, errors.New("invalid canonical tarstream identity")
	}
	copy(digest[:], decoded)
	return digest, nil
}
