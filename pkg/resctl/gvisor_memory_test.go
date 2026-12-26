package resctl

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
)

func gvisorTestController(t *testing.T) *MemoryController {
	t.Helper()
	dir := newMemoryCgroup(t, "max", "0")
	for k, v := range map[string]string{"memory.max": strconv.Itoa(1088 << 20), "memory.events": "high 0\noom 0\noom_kill 0\n"} {
		if err := writeCgFile(dir, k, v); err != nil {
			t.Fatal(err)
		}
	}
	m, err := newGVisorController(MemoryControllerOptions{Config: memoryTestConfig(dir), CgroupPath: dir, Interval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func gvisorReport(seq, used uint64) proto.MemReport {
	const capacity = 1 << 30
	return proto.MemReport{Epoch: 2, Seq: seq, MemTotalBytes: capacity, MemAvailableBytes: capacity - used, MemFreeBytes: capacity - used, CachedBytes: used}
}

func TestGVisorMemoryPolicy(t *testing.T) {
	m := gvisorTestController(t)
	ctx := context.Background()
	check := func(want uint64) {
		t.Helper()
		got, err := m.gvisorHigh()
		if err != nil || got != want<<20 || got != m.state.HostMemoryHigh {
			t.Fatalf("high=%d want %d MiB err=%v", got, want, err)
		}
		if m.state.CurrentBudget != 1<<30 || m.state.ObservedBudget != 1<<30 || m.state.Reservation != 1<<30 || m.state.BalloonCurrent != 0 || m.state.BalloonTarget != 0 {
			t.Fatalf("incorrect charge or balloon state: %+v", m.state)
		}
		if err := m.verifyGVisorLimit(); err != nil {
			t.Fatal(err)
		}
	}
	submit := func(seq uint64) {
		t.Helper()
		if err := m.processReportLocked(ctx, gvisorReport(seq, 96<<20)); err != nil {
			t.Fatal(err)
		}
	}
	check(1088)
	submit(1)
	check(1024)
	submit(2)
	check(960)
	if m.state.DemandMemory != 96<<20 {
		t.Fatalf("demand depends on reduced watermark or Cached: %+v", m.state)
	}
	if err := writeCgFile(m.cgroupPath, "memory.events", "high 1\noom 0\noom_kill 0\n"); err != nil {
		t.Fatal(err)
	}
	if err := m.retryLocked(ctx); err != nil {
		t.Fatal(err)
	}
	check(1024)
	submit(3)
	check(1024)
	submit(4)
	check(960)
	if err := writeCgFile(m.cgroupPath, "memory.current", strconv.Itoa(900<<20)); err != nil {
		t.Fatal(err)
	}
	submit(5)
	check(960)
	if err := writeCgFile(m.cgroupPath, "memory.events", "high 2\noom 1\noom_kill 0\n"); err != nil {
		t.Fatal(err)
	}
	if err := m.retryLocked(ctx); err != nil {
		t.Fatal(err)
	}
	check(1088)
}

func TestGVisorFailsClosed(t *testing.T) {
	m := gvisorTestController(t)
	ctx := context.Background()
	for _, field := range []string{"MemAvailable", "MemFree", "MemTotal", "over"} {
		r := gvisorReport(1, 96<<20)
		switch field {
		case "MemAvailable":
			r.MemAvailableBytes--
		case "MemFree":
			r.MemFreeBytes++
		case "MemTotal":
			r.MemTotalBytes--
		case "over":
			r.MemAvailableBytes, r.MemFreeBytes = 2<<30, 2<<30
		}
		if err := m.processReportLocked(ctx, r); err == nil {
			t.Fatalf("accepted corrupt %s", field)
		}
	}
	for _, s := range []string{"high 0\noom 1", "oom_kill 0\nhigh 0\nhigh 1\noom 0", "high bad\noom 0\noom_kill 0"} {
		if err := writeCgFile(m.cgroupPath, "memory.events", s); err != nil {
			t.Fatal(err)
		}
		if err := m.processReportLocked(ctx, gvisorReport(2, 0)); err == nil {
			t.Fatalf("accepted bad memory.events %q", s)
		}
	}
	if err := os.Remove(filepath.Join(m.cgroupPath, "memory.events")); err != nil {
		t.Fatal(err)
	}
	if err := m.processReportLocked(ctx, gvisorReport(3, 0)); err == nil {
		t.Fatal("accepted missing memory.events")
	}
	if got, err := m.gvisorHigh(); err != nil || got != 1088<<20 {
		t.Fatalf("watermark changed: %d %v", got, err)
	}
	cfg := memoryTestConfig(m.cgroupPath)
	if _, err := SetupGVisorCgroup(cfg); err == nil {
		t.Fatal("accepted a non-cgroup directory")
	}
	if _, err := NewGVisorMemoryController(MemoryControllerOptions{Config: cfg, CgroupPath: m.cgroupPath}); err == nil {
		t.Fatal("accepted a non-cgroup directory for control")
	}
	if _, err := newGVisorController(MemoryControllerOptions{Config: cfg, CgroupPath: m.cgroupPath, InitialBudget: 128 << 20}); err == nil {
		t.Fatal("accepted a partial reservation")
	}
}

func TestGVisorSnapshotAndRestore(t *testing.T) {
	m := gvisorTestController(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	defer m.Stop()
	if m.SubmitGuestReport(gvisorReport(1, 0)) {
		t.Fatal("report accepted before restore ACK")
	}
	if err := m.StartRestore(ctx, 0); err != nil {
		t.Fatal(err)
	}
	release, err := m.BeginSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if !m.SubmitGuestReport(gvisorReport(1, 0)) {
		t.Fatal("fresh report rejected")
	}
	if !m.SubmitGuestReport(gvisorReport(2, 0)) {
		t.Fatal("fresh report rejected")
	}
	snapshot, err := m.CaptureState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Reservation != 1<<30 || snapshot.HostMemoryHigh != 1088<<20 || snapshot.ReportSeq != 0 {
		t.Fatalf("state changed across snapshot gate: %+v", snapshot)
	}
	release()
	for m.State().ReportSeq != 2 && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if got := m.State(); got.HostMemoryHigh != 1024<<20 || got.ReportSeq != 2 {
		t.Fatalf("expected one fresh shrink after snapshot, got %+v", got)
	}
	if err := writeCgFile(m.cgroupPath, "memory.max", "max"); err != nil {
		t.Fatal(err)
	}
	release, err = m.BeginSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err := m.CaptureState(ctx); err == nil {
		t.Fatal("captured a changed hard limit")
	}
}
