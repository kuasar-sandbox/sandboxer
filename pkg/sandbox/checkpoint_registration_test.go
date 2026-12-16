package sandbox

import (
	"errors"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

func TestRegistrationWatchOnlyContinuesOnLayoutProgress(t *testing.T) {
	base := time.Now()
	pending := &resource.ControllerError{Reason: "holder_pending"}
	w := registrationWatch{lastAdvance: base}
	for _, step := range []struct {
		at        time.Duration
		delta     uint64
		wantAbort bool
	}{
		{29 * time.Second, 4096, false},
		{30 * time.Second, 0, false},
		{58 * time.Second, 4096, false},
		{88 * time.Second, 8192, false},
		{118*time.Second - time.Nanosecond, 0, false},
		{118 * time.Second, 0, true},
	} {
		if got := w.shouldAbort(base.Add(step.at), step.delta, pending); got != step.wantAbort {
			t.Fatalf("age=%s delta=%d abort=%t", step.at, step.delta, got)
		}
	}
	if w.logicalBytes != 16384 {
		t.Fatalf("logical bytes=%d", w.logicalBytes)
	}
	fresh := registrationWatch{lastAdvance: base}
	if !fresh.shouldAbort(base.Add(30*time.Second), 0, pending) {
		t.Fatal("no progress must still expire after 30s")
	}
}

func TestRegistrationWatchRequiresDefinitiveRejection(t *testing.T) {
	now := time.Now()
	w := registrationWatch{lastAdvance: now.Add(-time.Hour)}
	for _, err := range []error{nil, &resource.TransportError{Err: errors.New("lost reply")}, &resource.ControllerError{Reason: "unavailable"}} {
		if w.shouldAbort(now, 0, err) {
			t.Fatalf("uncertain or committed split authorized abort: %v", err)
		}
	}
	if !w.shouldAbort(now, 4096, &resource.ControllerError{Reason: "split_not_committed"}) {
		t.Fatal("progress masked definitive rejection")
	}
}
