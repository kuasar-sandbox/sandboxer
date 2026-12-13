package carrier

import (
	"context"
	"sync/atomic"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tailzip"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
)

// TarStreamProvider owns identity preparation for one immutable logical view.
// The owner retains its pin until all dependent reads and writes finish.
type TarStreamProvider interface {
	PrepareTarStream(context.Context, string) (*tarstream.Prepared, error)
}

// Frozen adapts an immutable source at its production boundary. A native
// provider is authoritative, including on error. Keep the returned provider
// for the lifetime of this view only.
func Frozen(src sparse.Source) TarStreamProvider {
	if native, ok := src.(TarStreamProvider); ok {
		return native
	}
	return &frozen{src: src, gate: make(chan struct{}, 1)}
}

type frozen struct {
	src   sparse.Source
	gate  chan struct{}
	ready atomic.Pointer[tarstream.Prepared]
}

func (v *frozen) PrepareTarStream(ctx context.Context, name string) (*tarstream.Prepared, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case v.gate <- struct{}{}:
	}
	defer func() { <-v.gate }()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	src := v.src
	if ready := v.ready.Load(); ready != nil {
		if ready.Name() == name {
			return ready, nil
		}
		src = ready // Reuse the payload, even when the requested name changes.
	}
	p, err := tarstream.Prepare(ctx, name, src, 0)
	if err == nil {
		v.ready.Store(p)
	}
	return p, err
}

// Prepare validates a provider result before it can be used by a derived view.
func Prepare(ctx context.Context, name string, src sparse.Source) (*tarstream.Prepared, error) {
	return prepareWith(ctx, name, src, Frozen(src))
}

func prepareWith(ctx context.Context, name string, src sparse.Source, provider TarStreamProvider) (*tarstream.Prepared, error) {
	if src == nil || name == "" {
		return nil, tarstream.ErrInvalidDigest
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p, err := provider.PrepareTarStream(ctx, name)
	if err != nil {
		return nil, err
	}
	if p == nil || p.Name() != name || p.Size() != src.Size() {
		return nil, tarstream.ErrInvalidDigest
	}
	return p, ctx.Err()
}

func (s *sourceInfo) PrepareTarStream(ctx context.Context, name string) (*tarstream.Prepared, error) {
	return prepareWith(ctx, name, s.Source, s.provider)
}

// AppendZIP keeps the payload producer available until the final view is
// selected. Building or opening a transient root does not measure any data.
func AppendZIP(payload sparse.Source, tail []byte) (sparse.Source, error) {
	src, err := tailzip.Append(payload, tail, tailzip.Options{})
	if err != nil {
		return nil, err
	}
	if _, ok := payload.(TarStreamProvider); !ok {
		return src, nil
	}
	return &appended{Source: src, IdentityProvider: src.(tarstream.IdentityProvider), payload: payload, tail: tail}, nil
}

type appended struct {
	sparse.Source
	tarstream.IdentityProvider
	payload sparse.Source
	tail    []byte
}

func (a *appended) PrepareTarStream(ctx context.Context, name string) (*tarstream.Prepared, error) {
	payload, err := Prepare(ctx, name, a.payload)
	if err != nil {
		return nil, err
	}
	boundary, _, ok := payload.PayloadCommitment()
	if !ok || boundary != payload.Size() {
		return nil, tarstream.ErrInvalidDigest
	}
	full, err := tailzip.Append(payload, a.tail, tailzip.Options{})
	if err != nil {
		return nil, err
	}
	return tarstream.Prepare(ctx, name, full, 0)
}

// sectionOwner strips only transparent provenance and lifetime wrappers.
// In particular, a raw stream with provenance is not a native producer.
func sectionOwner(src sparse.Source) sparse.Source {
	for {
		switch s := src.(type) {
		case *sourceInfo:
			src = s.Source
		case *OwnedStream:
			src = s.Source
		default:
			return src
		}
	}
}

// PrepareSection preserves the full declaration or the exact payload prefix.
// An unrelated subrange has its own sparse layout and identity.
func PrepareSection(ctx context.Context, name string, view tailzip.Section) (*tarstream.Prepared, error) {
	if view.Base != 0 {
		return tarstream.Prepare(ctx, name, view, 0)
	}
	if view.Size() == view.Source.Size() {
		return Prepare(ctx, name, view.Source)
	}
	src := sectionOwner(view.Source)
	if a, ok := src.(*appended); ok && view.Size() == a.payload.Size() {
		return Prepare(ctx, name, a.payload)
	}
	if _, native := src.(TarStreamProvider); native {
		// A provider of the whole artifact need not implement the optional
		// synchronous IdentityProvider. Honor its errors before using a prefix.
		full, err := Prepare(ctx, name, src)
		if err != nil {
			return nil, err
		}
		view.Source = full
	}
	return tarstream.Prepare(ctx, name, view, 0)
}
