package carrier

import (
	"context"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

// Layered keeps the original stream and its ownership for the lifetime of
// the disk. Bind lazy child lookups only for the current read or encoder.
func Layered(layers ...fetch.Stream) fetch.Stream {
	stream := fetch.NewLayered(layers...)
	if len(layers) > 1 {
		for _, layer := range layers {
			if _, ok := layer.(contextLayout); ok {
				return &Layers{Stream: stream, layers: layers}
			}
		}
	}
	return stream
}

// Layers is a layered disk with operation-scoped child lookups.
type Layers struct {
	fetch.Stream
	layers []fetch.Stream
}

type requestLayer struct {
	fetch.Stream
	ctx context.Context
}

func (l requestLayer) RunAt(off, limit uint64) (sparse.Run, error) {
	return RunAtContext(l.ctx, l.Stream, off, limit)
}

func (s *Layers) bind(ctx context.Context) fetch.Stream {
	bound := make([]fetch.Stream, len(s.layers))
	for i, l := range s.layers {
		bound[i] = requestLayer{l, ctx}
	}
	return fetch.NewLayered(bound...)
}

func (s *Layers) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	return s.bind(ctx).RunAt(off, limit)
}

func (s *Layers) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	return s.bind(ctx).ReadAt(ctx, b, off)
}

// All checks a property of the selected layers without exposing ownership.
func (s *Layers) All(check func(sparse.Source) bool) bool {
	for _, layer := range s.layers {
		if !check(layer) {
			return false
		}
	}
	return true
}

func (s *Layers) Prefetch(ctx context.Context) error {
	if p, ok := s.bind(ctx).(fetch.Prefetcher); ok {
		return p.Prefetch(ctx)
	}
	return nil
}
