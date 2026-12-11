package resource

import (
	"context"
	"errors"
	"fmt"
	"os"
)

// HolderClient is the optional resource wrapper around content Runtime. It
// never appears in a content record, RPC or Source. The originating runtime
// authenticates Split independently; this client never receives its token.
type HolderClient struct {
	Client   *Client
	Lease    *LeaseHandle
	SourceID string
	account  *ClientAccount
}

func NewHolderClient(ctx context.Context, socket, id, source string, producer ProcessIdentity) (_ *HolderClient, retErr error) {
	if !ValidClientID(id) || !ValidClientID(source) || id == source {
		return nil, errors.New("resource: invalid holder/source CID")
	}
	identity, err := CanonicalSocketPath(socket)
	if err != nil {
		return nil, err
	}
	parent, err := ReadLease(InstanceLeasePath(identity, source))
	if err != nil {
		return nil, err
	}
	if parent.Version != InstanceLeaseVersion || parent.Role != RoleRuntime || parent.ClientID != source || parent.Process != producer || parent.CleanupScope == "" {
		return nil, errors.New("resource: source instance has no exact controlled startup scope")
	}
	if alive, err := producer.Alive(); err != nil || !alive {
		return nil, errors.Join(errors.New("resource: source process unavailable before registration"), err)
	}
	self, err := IdentifyProcess(os.Getpid())
	if err != nil {
		return nil, err
	}
	path, err := ProcessCgroup(self.PID)
	if err != nil {
		return nil, err
	}
	if !WithinScope(parent.CleanupScope, path) {
		return nil, errors.New("resource: pending holder is outside source cleanup scope")
	}
	l, err := CreateLease(Lease{Version: InstanceLeaseVersion, ClientID: id, SandboxID: parent.SandboxID, Role: RoleHolder, PID: self.PID, Process: self,
		SourceClientID: source, ControllerSocket: identity, CgroupPath: HolderScopePath(id), CleanupScope: parent.CleanupScope, ClientFeatures: []string{FeatureClientInstances}})
	if err != nil {
		return nil, err
	}
	h := &HolderClient{Client: &Client{SocketPath: socket, ClientID: id, SandboxID: parent.SandboxID}, Lease: l, SourceID: source}
	// On error the caller still owns its source FD. A failed registration
	// leaves an immutable lease for conservative process-death inventory.
	defer func() {
		if retErr != nil {
			h.Client.Close()
			l.Leave()
		}
	}()
	if err := h.register(ctx); err != nil {
		return nil, err
	}
	return h, nil
}

// Registration retries keep the same process and immutable lease. Replacing
// the process after an uncertain durable write would reuse an already bound CID.
func (h *HolderClient) register(ctx context.Context) error {
	for {
		var err error
		if err = ctx.Err(); err != nil {
			return err
		}
		if !h.Client.Connected() {
			if err = h.Client.ConnectContext(ctx); err != nil {
				if err = instanceRetry(ctx); err != nil {
					return err
				}
				continue
			}
		}
		if err == nil {
			h.account, err = h.Client.RegisterInstance(ctx, h.SourceID)
		}
		if err == nil {
			return nil
		}
		if !retryHolderRequest(err) {
			return err
		}
		h.Client.Close()
		if err = instanceRetry(ctx); err != nil {
			return err
		}
	}
}

func retryHolderRequest(err error) bool {
	var rejected *ControllerError
	return IsTransportError(err) || errors.As(err, &rejected) && rejected.Reason == "resource_retry"
}

// WaitSplit confirms this CID's fixed quota. It does not apply the value to a
// balloon or cgroup limit, and waits without holding coordinator locks.
func (h *HolderClient) WaitSplit(ctx context.Context) (ClientAccount, error) {
	for {
		if err := ctx.Err(); err != nil {
			return ClientAccount{}, err
		}
		var a *ClientAccount
		var err error
		if !h.Client.Connected() {
			err = h.register(ctx)
			a = h.account
		} else {
			a, err = h.Client.InstanceAccount(ctx)
		}
		if err != nil {
			if !retryHolderRequest(err) {
				return ClientAccount{}, err
			}
			h.Client.Close()
		} else {
			h.account = a
			if a.Phase == PhaseActive && a.Role == RoleHolder && a.SplitSource == h.SourceID && a.Memory > 0 {
				return *a, nil
			}
			if a.Phase != PhasePending {
				return ClientAccount{}, fmt.Errorf("resource: holder entered unexpected phase %s", a.Phase)
			}
		}
		if err = instanceRetry(ctx); err != nil {
			return ClientAccount{}, err
		}
	}
}

// Release follows source closure and joined I/O. It remains alive until the
// originating runtime has also proved its old VMM and mappings cleaned up.
func (h *HolderClient) Release(ctx context.Context) error {
	if err := h.Client.ReleaseInstance(ctx, "holder content ended"); err != nil {
		return err
	}
	return errors.Join(h.Client.Close(), h.Lease.Close())
}
