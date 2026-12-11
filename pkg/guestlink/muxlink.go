package guestlink

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"syscall"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/mux"
	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
	"github.com/kuasar-sandbox/sandboxer/pkg/stdio"
)

// MUXLink holds the live stdio MUX session and its bridge-cleanup func —
// the host-side counterpart of the guest's consoleBridge. Exactly one
// stdio MUX exists at a time, but which connection backs it changes across
// cold-start launch → restore → attach. MUXLink guards the pair so a
// snapshot handler (running on the ctl.sock server's goroutine) can swap
// in a fresh session via Reattach without racing the lifecycle's teardown.
//
// The zero value is an empty link (no session).
type MUXLink struct {
	mu      sync.Mutex
	sess    *mux.Session
	cleanup func()
}

// Set records the current session and its bridge cleanup. Called once
// after the initial bridge (cold start: LaunchServer.OnMUXReady; restore:
// after OpenMUXViaRestore) and again after each successful Reattach. Any
// previously held pair is replaced without cleanup — callers Teardown
// first (Reattach does).
func (l *MUXLink) Set(sess *mux.Session, cleanup func()) {
	l.mu.Lock()
	l.sess, l.cleanup = sess, cleanup
	l.mu.Unlock()
}

// Teardown closes the current MUX connection (unblocking the bridge pumps)
// and runs its cleanup (restores the terminal in tty mode, drains the
// guest→host pumps), then clears the link. Idempotent; a no-op when empty.
func (l *MUXLink) Teardown() {
	l.mu.Lock()
	s, c := l.sess, l.cleanup
	l.sess, l.cleanup = nil, nil
	l.mu.Unlock()
	if s != nil {
		_ = s.Close()
	}
	if c != nil {
		c()
	}
}

const (
	attachRecoveryTimeout = 30 * time.Second
	attachRetryInitial    = 100 * time.Millisecond
	attachRetryMaximum    = time.Second
)

// Reattach tears down the old MUX and bridges a new one after a failed
// capture or snapshot resume. The live bridge belongs to ctx, even after
// the shorter handshake and retry budget expires.
func (l *MUXLink) Reattach(ctx context.Context, client *HostClient, mode stdio.Mode) error {
	return l.reattach(ctx, client, mode, attachRecoveryTimeout)
}

func (l *MUXLink) reattach(ctx context.Context, client *HostClient, mode stdio.Mode, budget time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	l.Teardown()
	recoveryCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	var lastErr error
	var retriedGuestError bool
	backoff := attachRetryInitial
	for attempt := uint32(1); ; attempt++ {
		if err := recoveryCtx.Err(); err != nil {
			return fmt.Errorf("attach recovery stopped after %d attempts: %w", attempt-1, errors.Join(err, lastErr))
		}
		conn, established, err := OpenMUXViaAttachContext(recoveryCtx, client, attempt, proto.DeadlineAttach)
		if err == nil {
			if err := recoveryCtx.Err(); err != nil {
				_ = conn.Close()
				return fmt.Errorf("attach recovery stopped after %d attempts: %w", attempt, err)
			}
			ss := stdio.StreamSetFor(established)
			sess := mux.NewSession(conn, ss, mux.Options{})
			cleanup, bridgeErr := mode.Bridge(ctx, sess, ss)
			if bridgeErr != nil {
				_ = sess.Close()
				return fmt.Errorf("attach recovery bridge after %d attempts: %w", attempt, bridgeErr)
			}
			l.Set(sess, cleanup)
			return nil
		}
		if recoveryCtx.Err() != nil {
			return fmt.Errorf("attach recovery stopped after %d attempts: %w", attempt, errors.Join(recoveryCtx.Err(), lastErr))
		}

		// The guest may have replaced its MUX before the ACK was lost.
		// TypeError also covers transient thaw failures. Keep the existing
		// single retry for such replies without parsing guest error text.
		var reply *protoMismatchErr
		switch {
		case retryableRestoreDialError(err), errors.Is(err, syscall.ECONNREFUSED), errors.Is(err, syscall.ENOENT):
		case errors.As(err, &reply) && reply.got == proto.TypeError && !retriedGuestError:
			retriedGuestError = true
		default:
			return fmt.Errorf("attach recovery failed after %d attempts: %w", attempt, err)
		}
		lastErr = err
		if client.Logf != nil {
			client.Logf("attach recovery attempt %d failed: %v; retrying in %s", attempt, err, backoff)
		}
		select {
		case <-time.After(backoff):
		case <-recoveryCtx.Done():
		}
		backoff = min(2*backoff, attachRetryMaximum)
	}
}
