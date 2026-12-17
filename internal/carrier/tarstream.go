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
	return newFrozen(src)
}

func newFrozen(src sparse.Source) *frozen {
	return &frozen{src: src, gate: make(chan struct{}, 1)}
}

type frozen struct {
	src   sparse.Source
	gate  chan struct{}
	ready atomic.Pointer[tarstream.Prepared]
}

func (v *frozen) PrepareTarStream(ctx context.Context, name string) (*tarstream.Prepared, error) {
	return v.prepare(ctx, name, v.src)
}

func (v *frozen) prepare(ctx context.Context, name string, src sparse.Source) (*tarstream.Prepared, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case v.gate <- struct{}{}:
	}
	defer func() { <-v.gate }()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if ready := v.ready.Load(); ready != nil {
		if ready.Name() == name {
			return ready, nil
		}
		src = ready // Reuse the payload, even when the requested name changes.
	}
	// Measurement is synchronous. Never store an operation context in
	// ready: a pin can be prepared once and written by many publishers.
	request := &layoutRequest{Source: src, ctx: ctx}
	p, err := tarstream.Prepare(ctx, name, request.view(), 0)
	request.ctx = nil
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
	view := zipView{Source: src, IdentityProvider: src.(tarstream.IdentityProvider), payload: payload}
	if _, ok := payload.(TarStreamProvider); !ok {
		return &view, nil
	}
	return &appended{zipView: view, tail: tail}, nil
}

// Keep layout forwarding separate from native producer capability.
type zipView struct {
	sparse.Source
	tarstream.IdentityProvider
	payload sparse.Source
}

// The ZIP tail is immutable and needs no borrow of the payload.
func (a *zipView) AllReadInputs(check InputCheck) bool { return check(a.payload) }

func (a *zipView) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if off >= a.payload.Size() || limit == 0 {
		return a.Source.RunAt(off, limit)
	}
	return sectionRunAt(ctx, tailzip.Section{Source: a.payload, Length: a.payload.Size()}, off, limit)
}

type appended struct {
	zipView
	tail []byte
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

// Section binds a producer to one immutable range for its entire lifetime.
type Section struct {
	tailzip.Section
	TarStreamProvider
}

// WithLayoutContext adapts context-free RunAt calls inside a synchronous
// encoder. Select provenance and native providers before binding this view.
func WithLayoutContext(ctx context.Context, src sparse.Source) sparse.Source {
	return (&layoutRequest{Source: src, ctx: ctx}).view()
}

// PrepareForWrite binds the layout for this write only. Reuse the verified
// identity, including its payload boundary, without remeasuring the data.
func PrepareForWrite(ctx context.Context, name string, src sparse.Source) (*tarstream.Prepared, error) {
	p, err := Prepare(ctx, name, src)
	if err != nil {
		return nil, err
	}
	if _, ok := src.(contextLayout); !ok {
		return p, nil
	}
	return tarstream.Prepare(ctx, name, declaredLayout{WithLayoutContext(ctx, src), p}, 0)
}

type declaredLayout struct {
	sparse.Source
	tarstream.IdentityProvider
}

type layoutRequest struct {
	sparse.Source
	ctx context.Context
}

func (r *layoutRequest) view() sparse.Source {
	switch r.Source.(type) {
	case contextLayout, tailzip.Section:
		if id, ok := r.Source.(tarstream.IdentityProvider); ok {
			return declaredLayout{r, id}
		}
		return r
	default:
		return r.Source
	}
}

func (r layoutRequest) RunAt(off, limit uint64) (sparse.Run, error) {
	if r.ctx == nil {
		return r.Source.RunAt(off, limit)
	}
	if section, ok := r.Source.(tailzip.Section); ok {
		return sectionRunAt(r.ctx, section, off, limit)
	}
	return RunAtContext(r.ctx, r.Source, off, limit)
}

func sectionRunAt(ctx context.Context, view tailzip.Section, off, limit uint64) (sparse.Run, error) {
	if view.Source != nil {
		view.Source = layoutRequest{Source: view.Source, ctx: ctx}
	}
	return view.RunAt(off, limit)
}

func (s Section) AllReadInputs(check InputCheck) bool { return check(s.Source) }

func (s Section) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	return sectionRunAt(ctx, s.Section, off, limit)
}

// BindSection preserves full declarations and measures a selected legacy
// prefix on demand. Other sections never need to prepare the original stream.
func BindSection(view tailzip.Section) Section {
	if view.Base == 0 {
		if view.Size() == view.Source.Size() {
			return Section{view, Frozen(view.Source)}
		}
		src := sectionOwner(view.Source)
		if a, ok := src.(*appended); ok && view.Size() == a.payload.Size() {
			return Section{view, Frozen(a.payload)}
		}
		if _, ok := src.(TarStreamProvider); ok {
			return Section{view, &nativeSection{view: view, owner: src, fallback: newFrozen(view)}}
		}
	}
	return Section{view, Frozen(view)}
}

type nativeSection struct {
	view     tailzip.Section
	owner    sparse.Source
	fallback *frozen
}

func (s *nativeSection) PrepareTarStream(ctx context.Context, name string) (*tarstream.Prepared, error) {
	// Always honor the whole producer, including a refusal on a later call.
	full, err := Prepare(ctx, name, s.owner)
	if err != nil {
		return nil, err
	}
	view := s.view
	view.Source = full
	return s.fallback.prepare(ctx, name, view)
}
