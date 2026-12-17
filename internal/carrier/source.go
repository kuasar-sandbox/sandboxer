// Package carrier records the physical provenance of an already selected
// immutable payload. This is operation-local metadata, never a file format.
package carrier

import (
	"context"
	"io"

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

// ReadComposition describes immutable wrappers whose concurrent read safety
// depends only on their inputs. A wrapper with its own mutable read state
// must provide its own synchronization or leave this capability absent.
type ReadComposition interface {
	AllReadInputs(InputCheck) bool
}

type InputCheck func(sparse.Source) bool

func (s *sourceInfo) AllReadInputs(check InputCheck) bool { return check(s.Source) }

type contextLayout interface {
	RunAtContext(context.Context, uint64, uint64) (sparse.Run, error)
}

// RunAtContext forwards one layout request through a carrier without tying
// an immutable source or any of its other users to the request lifetime.
func RunAtContext(ctx context.Context, src sparse.Source, off, limit uint64) (sparse.Run, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s, ok := src.(contextLayout); ok {
		return s.RunAtContext(ctx, off, limit)
	}
	return src.RunAt(off, limit)
}

func (s *sourceInfo) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	return RunAtContext(ctx, s.Source, off, limit)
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
