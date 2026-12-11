package sandbox

import (
	"context"
	"errors"
	"slices"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
)

// WaitLiveReceive releases runtime resolver handles. Independent holder
// processes retain and finish content after this runtime exits.
func (r *Runtime) WaitLiveReceive(ctx context.Context) error {
	r.mu.Lock()
	owner, owned := r.liveOwner, r.ownLiveOwner
	bound := slices.Clone(r.liveBindOwners)
	r.mu.Unlock()
	var err error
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
