// Package carrier records the physical provenance of an already selected
// immutable payload. This is operation-local metadata, never a file format.
package carrier

import (
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/bundle"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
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
	return &sourceInfo{Source: source, info: info}
}
func Stream(stream fetch.Stream, info Info) fetch.Stream {
	return &streamInfo{sourceInfo: sourceInfo{Source: stream, info: info}, owner: stream}
}

type sourceInfo struct {
	sparse.Source
	info Info
}

func (s *sourceInfo) ArtifactCarrier() Info { return s.info }
func (s *sourceInfo) TarStreamDigest(name string) ([32]byte, bool) {
	if p, ok := s.Source.(tarstream.IdentityProvider); ok {
		return p.TarStreamDigest(name)
	}
	return [32]byte{}, false
}
func (s *sourceInfo) PayloadCommitment() (uint64, [32]byte, bool) {
	if p, ok := s.Source.(tarstream.IdentityProvider); ok {
		return p.PayloadCommitment()
	}
	return s.Size(), [32]byte{}, false
}

type streamInfo struct {
	sourceInfo
	owner fetch.Stream
}

func (s *streamInfo) Close() error { return s.owner.Close() }
