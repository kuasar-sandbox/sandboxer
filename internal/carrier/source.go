// Package carrier records the physical provenance of an already selected
// immutable payload. This is operation-local metadata, never a file format.
package carrier

import (
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/bundle"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"io"
)

type ExactManifest struct {
	Reader *bundle.Reader
	Key    store.ContentKey
}
type Info struct {
	Format string
	Exact  *ExactManifest
}
type Provider interface{ ArtifactCarrier() Info }

func Of(source sparse.Source) Info {
	if p, ok := source.(Provider); ok {
		return p.ArtifactCarrier()
	}
	return Info{}
}

// Metadata changes preserve the payload's format but not the complete object's identity.
func Inherit(source, origin sparse.Source) sparse.Source {
	info := Of(origin)
	info.Exact = nil
	return WithInfo(source, info)
}
func WithInfo(source sparse.Source, info Info) sparse.Source {
	view := bindSource(source, info)
	return &view
}
func Stream(stream fetch.Stream, info Info) fetch.Stream {
	return &OwnedStream{sourceInfo: bindSource(stream, info), owner: stream}
}

type sourceInfo struct {
	sparse.Source
	info     Info
	provider TarStreamProvider
}

func bindSource(source sparse.Source, info Info) sourceInfo {
	return sourceInfo{Source: source, info: info, provider: Frozen(source)}
}

func (s *sourceInfo) ArtifactCarrier() Info { return s.info }
func (s *sourceInfo) TarStreamDigest(name string) ([32]byte, bool) {
	if p, ok := s.Source.(tarstream.IdentityProvider); ok {
		return p.TarStreamDigest(name)
	}
	return [32]byte{}, false
}
func (s *sourceInfo) PayloadCommitment() (uint64, [32]byte, bool) {
	// A prefix can borrow a completed measurement without preparing the
	// whole legacy stream just to identify a smaller section.
	if legacy, ok := s.provider.(*frozen); ok {
		if ready := legacy.ready.Load(); ready != nil {
			return ready.PayloadCommitment()
		}
	}
	if p, ok := s.Source.(tarstream.IdentityProvider); ok {
		return p.PayloadCommitment()
	}
	return s.Size(), [32]byte{}, false
}

// OwnedStream forwards a logical source unchanged and releases its owner on Close.
type OwnedStream struct {
	sourceInfo
	owner io.Closer
}

// WithOwner preserves the source identity and provenance. A nil owner borrows the view.
func WithOwner(source sparse.Source, owner io.Closer) *OwnedStream {
	return &OwnedStream{sourceInfo: bindSource(source, Of(source)), owner: owner}
}

func (s *OwnedStream) ResolvedPath() string {
	if p, ok := s.Source.(interface{ ResolvedPath() string }); ok {
		return p.ResolvedPath()
	}
	return ""
}

func (s *OwnedStream) Close() error {
	if s.owner == nil {
		return nil
	}
	return s.owner.Close()
}
