package artifact

import (
	"context"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
)

// One Live plan can serve many registrations. Bind each request to its
// own layout lookups, including those made by layered ReadAt internally.
// The original stream alone owns the children and closes them once.
func publicationLayers(layers []fetch.Stream, live bool) fetch.Stream {
	stream := fetch.NewLayered(layers...)
	if !live || len(layers) == 1 {
		return stream
	}
	return &liveLayers{Stream: stream, layers: layers}
}

type liveLayers struct {
	fetch.Stream
	layers []fetch.Stream
}

type liveRequestLayer struct {
	fetch.Stream
	ctx context.Context
}

func (l liveRequestLayer) RunAt(off, limit uint64) (sparse.Run, error) {
	return carrier.RunAtContext(l.ctx, l.Stream, off, limit)
}

func (s *liveLayers) bind(ctx context.Context) fetch.Stream {
	bound := make([]fetch.Stream, len(s.layers))
	for i, l := range s.layers {
		bound[i] = liveRequestLayer{l, ctx}
	}
	return fetch.NewLayered(bound...)
}

func (s *liveLayers) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	return s.bind(ctx).RunAt(off, limit)
}

func (s *liveLayers) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	return s.bind(ctx).ReadAt(ctx, b, off)
}
