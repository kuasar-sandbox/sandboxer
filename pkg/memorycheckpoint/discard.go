package memorycheckpoint

import (
	"context"
	"errors"
)

// DiscardCapture cannot settle a legacy physical responsibility on behalf of
// the previous implementation. It only reads its already-drained final fact.
func DiscardCapture(ctx context.Context, dir string, producer RunIdentity, id string) (*CaptureRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r, err := ReadRecord(dir, id)
	if err != nil {
		return nil, err
	}
	if r.Producer != producer {
		return nil, errors.New("memory checkpoint: discard producer mismatch")
	}
	if err := RequireLegacyDrained(*r); err != nil {
		return nil, err
	}
	return r, nil
}
