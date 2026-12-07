package sandbox

import (
	"context"
	"errors"
	"slices"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
)

// WaitLiveReceive follows retained Live responsibility beyond Runtime.Wait's
// VM exit. Readers may continue through the holder while this wait is pending.
func (r *Runtime) WaitLiveReceive(ctx context.Context) error {
	r.mu.Lock()
	owner, owned := r.liveOwner, r.ownLiveOwner
	bound := slices.Clone(r.liveBindOwners)
	r.mu.Unlock()
	var err error
	if owner != nil {
		err = owner.Wait(ctx)
		if ctx.Err() != nil {
			return err
		}
	}
	for _, owner := range bound {
		err = errors.Join(err, owner.Wait(ctx))
		if ctx.Err() != nil {
			return err
		}
	}
	// A later bound disk may borrow an earlier receiver. Finish all transfers
	// before releasing owners, then release in reverse dependency order.
	for i := len(bound) - 1; i >= 0; i-- {
		err = errors.Join(err, bound[i].Close())
	}
	if owner != nil && owned {
		err = errors.Join(err, owner.Close())
	}
	return err
}

// RetainLiveOwner transfers preparation ownership to the existing runtime
// lifecycle. It is shared by the restore adapter and cold-start implementation.
func RetainLiveOwner(ctx context.Context, owner *artifact.LiveOwner, owned bool) bool {
	r, _ := ctx.Value(runtimeOwnerKey{}).(*Runtime)
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.liveOwner != nil && r.liveOwner != owner {
		return false
	}
	r.liveOwner, r.ownLiveOwner = owner, owned
	return true
}
