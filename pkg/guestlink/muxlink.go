package guestlink

import (
	"context"
	"errors"
	"fmt"
	"sync"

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
	attachRetryMaximum   = time.Second
)

// Reattach tears down the current session, then re-establishes a fresh
// stdio MUX via an `attach` op against the guest's reverse-channel
// listener and bridges its streams onto mode's host stdio under ctx,
// recording the new pair on success.
//
// A failed attach handshake is ambiguous: the guest may have accepted the
// request and replaced its MUX before the acknowledgement was lost. Keep
// retrying transient/ambiguous handshake failures with bounded exponential
// backoff until the lifecycle owner cancels ctx or the 30-second recovery
// budget expires. The Guest orders lifecycle requests at admission, so a
// delayed earlier attach cannot overtake a later one. An explicit protocol
// rejection or a local bridge failure is not transient and is returned
// immediately.
//
// Used after failed capture recovery and snapshot resume. The caller owns the
// recovery lifetime; on error the link is left empty (the old session is gone).
// In tty mode the new bridge re-acquires the terminal; a keystroke arriving
// before the old stdin-copy goroutine notices the close may be dropped (it
// self-heals after one byte).
func (l *MUXLink) Reattach(ctx context.Context, client *HostClient, mode stdio.Mode) error {
	if ctx == nil {
		ctx = context.Background()
	}
	callerCtx := ctx
	recoveryCtx, cancel := context.WithTimeout(callerCtx, attachRecoveryTimeout)
	defer cancel()
	l.Teardown()

	var attempt uint32
	backoff := attachRetryInitial
	for {
		if err := recoveryCtx.Err(); err != nil {
			return fmt.Errorf("attach recovery canceled after %d attempts: %w", attempt, err)
		}
		attempt++
		conn, established, err := OpenMUXViaAttachContext(recoveryCtx, client, attempt, proto.DeadlineAttach)
		if err == nil {
			ss := stdio.StreamSetFor(established)
			sess := mux.NewSession(conn, ss, mux.Options{})
			cleanup, bridgeErr := mode.Bridge(callerCtx, sess, ss)
			if bridgeErr != nil {
				_ = sess.Close()
				return fmt.Errorf("attach recovery bridge after %d attempts: %w", attempt, bridgeErr)
			}
			l.Set(sess, cleanup)
			return nil
		}

		if recoveryErr := recoveryCtx.Err(); recoveryErr != nil {
			return fmt.Errorf("attach recovery canceled after %d attempts: %w", attempt, recoveryErr)
		}
		var rejection *protoMismatchErr
		if errors.As(err, &rejection) {
			return fmt.Errorf("attach recovery rejected after %d attempts: %w", attempt, err)
		}
		if client != nil && client.Logf != nil {
			client.Logf("attach recovery attempt %d failed: %v; retrying in %s", attempt, err, backoff)
		}

		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
		case <-recoveryCtx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return fmt.Errorf("attach recovery canceled after %d attempts: %w", attempt, recoveryCtx.Err())
		}
		backoff *= 2
		if backoff > attachRetryMaximum {
			backoff = attachRetryMaximum
		}
	}
}
