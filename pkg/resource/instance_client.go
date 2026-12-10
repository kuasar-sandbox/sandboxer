package resource

import (
	"context"
	"fmt"
	"time"
)

// RegisterInstance authenticates the exact lease and either registers a zero
// balance holder or recovers an existing client's cleanup session. It never
// admits a new runtime or applies an old absolute budget.
func (c *Client) RegisterInstance(ctx context.Context, source string) (*ClientAccount, error) {
	resp, err := c.roundTripContext(ctx, &Message{Type: TypeRegister, SourceClientID: source}, DeadlineAdmit)
	if err != nil {
		return nil, err
	}
	if err = checkAccountReply(resp, c.ClientID); err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.token = resp.Token
	c.mu.Unlock()
	return resp.Account, nil
}

func checkAccountReply(resp *Message, cid string) error {
	if resp.Type != TypeAck || !HasFeature(resp.ClientFeatures, FeatureClientInstances) || resp.Account == nil || resp.Account.ClientID != cid {
		return fmt.Errorf("resource: missing exact instance acknowledgement")
	}
	return resp.Account.Validate()
}

func (c *Client) InstanceAccount(ctx context.Context) (*ClientAccount, error) {
	resp, err := c.roundTripContext(ctx, &Message{Type: TypeHeartbeat, Token: c.Token()}, DeadlineHeartbeat)
	if err != nil {
		return nil, err
	}
	if err = checkAccountReply(resp, c.ClientID); err != nil {
		return nil, err
	}
	return resp.Account, nil
}

func (c *Client) SplitMemoryContext(ctx context.Context, holder string, revision uint64) (*ClientAccount, error) {
	if !ValidClientID(holder) || revision == 0 {
		return nil, fmt.Errorf("resource: invalid SplitMemory target/revision")
	}
	resp, err := c.roundTripContext(ctx, &Message{Type: TypeSplitMemory, Token: c.Token(), TargetClientID: holder, Revision: revision}, DeadlineRelease)
	if err != nil {
		return nil, err
	}
	if err = checkAccountReply(resp, holder); err != nil {
		return nil, err
	}
	return resp.Account, nil
}

// ReleaseInstance waits only for resource cleanup. It may outlive content
// service shutdown. A timeout leaves the account unsettled and retryable.
func (c *Client) ReleaseInstance(ctx context.Context, reason string) error {
	if !ValidClientID(c.ClientID) {
		return fmt.Errorf("resource: release requires CID")
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := c.lockContext(ctx); err != nil {
			return err
		}
		complete, connected, token := c.releasedCID == c.ClientID, c.conn != nil, c.token
		c.mu.Unlock()
		if complete {
			return nil
		}
		if !connected {
			if err := c.ConnectContext(ctx); err != nil {
				if err = instanceRetry(ctx); err != nil {
					return err
				}
				continue
			}
			account, err := c.RegisterInstance(ctx, "")
			if err != nil {
				if !IsTransportError(err) {
					return err
				}
				c.Close()
				if err = instanceRetry(ctx); err != nil {
					return err
				}
				continue
			}
			token = c.Token()
			if account.Phase == PhaseReleased {
				c.confirmInstanceRelease()
				return nil
			}
		}
		resp, err := c.roundTripContext(ctx, &Message{Type: TypeRelease, Token: token, Reason: reason}, DeadlineRelease)
		if err == nil {
			if err = checkAccountReply(resp, c.ClientID); err != nil {
				return err
			}
			if resp.Account.Phase != PhaseReleased {
				return fmt.Errorf("resource: premature release acknowledgement")
			}
			c.confirmInstanceRelease()
			return nil
		}
		if resp != nil && resp.Reason == "session_required" {
			c.Close() // Register must restore this CID before retrying its Release.
		} else if resp != nil && resp.Reason != "source_cleanup_pending" && resp.Reason != "resource_retry" && !IsTransportError(err) {
			return err
		}
		if err = instanceRetry(ctx); err != nil {
			return err
		}
	}
}

func (c *Client) confirmInstanceRelease() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.releasedCID, c.token = c.ClientID, ""
}

func instanceRetry(ctx context.Context) error {
	t := time.NewTimer(100 * time.Millisecond)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
