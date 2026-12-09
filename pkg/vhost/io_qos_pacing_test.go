package vhost

import (
	"context"
	"testing"
	"time"
)

// try reports the remaining delay for a fresh request on the test clock.
func (d *DiskIOBudget) try(ctx context.Context, write bool, size uint64, a, b <-chan struct{}) (time.Duration, error) {
	deadline, err := d.tryAdmit(ctx, write, size, a, b, time.Time{})
	if deadline.IsZero() {
		return 0, err
	}
	return deadline.Sub(d.owner.now()), err
}

func tryPacedIO(t *testing.T, disk *DiskIOBudget, write bool, retryAt time.Time) time.Time {
	t.Helper()
	deadline, err := disk.tryAdmit(t.Context(), write, 4096, nil, nil, retryAt)
	if err != nil {
		t.Fatal(err)
	}
	return deadline
}

func TestQoSPacingWithCoarseWakeups(t *testing.T) {
	const (
		requestSize = 4096
		waitFloor   = 1050 * time.Microsecond
		roundTrip   = 22 * time.Microsecond
	)
	for _, tc := range []struct {
		name       string
		total, per IOLimits
		write      bool
		wantIOPS   int
	}{
		{"per-disk read IOPS", IOLimits{ReadBandwidth: 100 << 20}, IOLimits{ReadIOPS: 10_000}, false, 10_000},
		{"aggregate write IOPS", IOLimits{WriteIOPS: 12_800}, IOLimits{WriteBandwidth: 100 << 20}, true, 12_800},
		{"per-disk write bandwidth", IOLimits{WriteIOPS: 12_800}, IOLimits{WriteBandwidth: requestSize * 10_000}, true, 10_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewIOController(tc.total, tc.per)
			ns, _ := fakeIOClock(c)
			d := c.NewDisk()
			var retryAt time.Time
			var admitted, waits int
			for ns.Load() < int64(time.Second) {
				retryAt = tryPacedIO(t, d, tc.write, retryAt)
				if !retryAt.IsZero() {
					delay := retryAt.Sub(c.now())
					if delay <= 0 {
						t.Fatalf("non-future retry deadline: %v", delay)
					}
					ns.Add(int64(max(delay, waitFloor)))
					waits++
					continue
				}
				admitted++
				ns.Add(int64(roundTrip))
			}
			if admitted < tc.wantIOPS*99/100 || admitted > tc.wantIOPS+1 {
				t.Errorf("admissions in one second = %d, configured IOPS = %d", admitted, tc.wantIOPS)
			}
			if waits == 0 || 7*waits > admitted {
				t.Errorf("%d waits for %d admissions", waits, admitted)
			}
		})
	}
}

func TestQoSPacingSharedDeadlineCannotReplayCredit(t *testing.T) {
	const interval = 100 * time.Microsecond
	c := NewIOController(IOLimits{ReadIOPS: 10_000}, IOLimits{})
	ns, base := fakeIOClock(c)
	if at := tryPacedIO(t, c.NewDisk(), false, time.Time{}); !at.IsZero() {
		t.Fatalf("first request waits until %v", at)
	}
	// These pending requests compete for slots from the same aggregate meter.
	var disks [20]*DiskIOBudget
	for i := range disks {
		disks[i] = c.NewDisk()
		if at := tryPacedIO(t, disks[i], false, time.Time{}); !at.Equal(base.Add(interval)) {
			t.Fatalf("disk %d has unexpected initial deadline %v", i, at)
		}
	}
	ns.Store(int64(1050 * time.Microsecond))
	admitted := 0
	for _, disk := range disks {
		if tryPacedIO(t, disk, false, base.Add(interval)).IsZero() {
			admitted++
		}
	}
	if admitted != 10 {
		t.Errorf("admitted %d competing requests with ten elapsed slots", admitted)
	}
}

func TestQoSPacingLimitsCatchUpAndDiscardsIdleCredit(t *testing.T) {
	const interval = 100 * time.Microsecond
	for _, idleAfterWake := range []bool{false, true} {
		c := NewIOController(IOLimits{}, IOLimits{ReadIOPS: 10_000})
		ns, base := fakeIOClock(c)
		d := c.NewDisk()
		if at := tryPacedIO(t, d, false, time.Time{}); !at.IsZero() {
			t.Fatalf("first request waits until %v", at)
		}
		at := tryPacedIO(t, d, false, time.Time{})
		if !at.Equal(base.Add(interval)) {
			t.Fatalf("unexpected initial deadline %v", at)
		}
		ns.Store(int64(time.Hour))
		if at := tryPacedIO(t, d, false, at); !at.IsZero() {
			t.Fatalf("late request waits until %v", at)
		}
		if idleAfterWake {
			// End the workload with compensation remaining. A new workload
			// after a long idle must again start with a single request.
			ns.Store(int64(2 * time.Hour))
			if at := tryPacedIO(t, d, false, time.Time{}); !at.IsZero() {
				t.Fatalf("first request after idle waits until %v", at)
			}
			if at := tryPacedIO(t, d, false, time.Time{}); !at.Equal(c.now().Add(interval)) {
				t.Fatalf("idle supplied burst credit: deadline %v", at)
			}
			continue
		}
		admitted := 1 // Include the late request itself.
		for tryPacedIO(t, d, false, time.Time{}).IsZero() {
			admitted++
			if admitted > int(ioMaxCatchUp/interval)+1 {
				t.Fatalf("late wake exceeded catch-up bound after %d admissions", admitted)
			}
		}
		if admitted < 2 {
			t.Fatal("late wake supplied no catch-up credit")
		}
	}
}

func TestQoSWaitSkipsTimerWhenNotificationCoversDeadline(t *testing.T) {
	c := NewIOController(IOLimits{}, IOLimits{ReadIOPS: 10_000})
	ns, _ := fakeIOClock(c)
	d := c.NewDisk()
	if at := tryPacedIO(t, d, false, time.Time{}); !at.IsZero() {
		t.Fatalf("first request waits until %v", at)
	}
	c.waiting = func() { t.Fatal("armed a timer after the admission deadline") }
	notifications := 0
	err := d.wait(t.Context(), false, 4096, nil, nil, func() error {
		notifications++
		ns.Store(int64(time.Millisecond))
		return nil
	})
	if err != nil || notifications != 1 {
		t.Fatalf("wait returned %v after %d notifications", err, notifications)
	}
}
