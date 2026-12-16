package artifact

import (
	"context"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
)

// Only the immutable disk payload belongs to the pin. The ZIP depends on
// rewritten refs and the prefetch windows belong to an individual operation.
type pinnedPayload struct {
	gate       chan struct{}
	commitment *[32]byte
}

type checkpointContent struct {
	*checkpointStream
	pin *pinnedPayload
}

func (pins *PinnedDiffCheckpoints) content(ctx context.Context, view *diffstore.View) *checkpointContent {
	value, _ := pins.payloads.LoadOrStore(view, &pinnedPayload{gate: make(chan struct{}, 1)})
	return &checkpointContent{checkpointStream: &checkpointStream{Source: checkpointExportView{view, ctx}}, pin: value.(*pinnedPayload)}
}

func (c *checkpointContent) PrepareTarStream(ctx context.Context, name string) (*tarstream.Prepared, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case c.pin.gate <- struct{}{}:
	}
	defer func() { <-c.pin.gate }()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// A native view can supply persistent identity without a measurement.
	// Its failure must not be obscured by the read-ahead wrapper.
	if _, ok := c.Source.(carrier.TarStreamProvider); ok {
		p, err := carrier.Prepare(ctx, name, c.Source)
		if err != nil {
			return nil, err
		}
		if n, _, known := p.PayloadCommitment(); !known || n != c.Size() {
			return nil, tarstream.ErrInvalidDigest
		}
		return p, nil
	}
	var src sparse.Source = c.checkpointStream
	if c.pin.commitment != nil {
		src = committedDisk{src, *c.pin.commitment}
	} else if id, ok := c.Source.(tarstream.IdentityProvider); ok {
		if n, digest, known := id.PayloadCommitment(); known {
			if n != c.Size() {
				return nil, tarstream.ErrInvalidDigest
			}
			src = committedDisk{src, digest}
		}
	}
	p, err := tarstream.Prepare(ctx, name, src, 0)
	if err != nil {
		return nil, err
	}
	n, digest, ok := p.PayloadCommitment()
	if !ok || n != c.Size() {
		return nil, tarstream.ErrInvalidDigest
	}
	if c.pin.commitment == nil {
		c.pin.commitment = &digest
	}
	return p, nil
}

type committedDisk struct {
	sparse.Source
	sum [32]byte
}

func (d committedDisk) TarStreamDigest(string) ([32]byte, bool)     { return [32]byte{}, false }
func (d committedDisk) PayloadCommitment() (uint64, [32]byte, bool) { return d.Size(), d.sum, true }
