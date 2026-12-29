package usage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/guestlink"
	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
	"golang.org/x/sys/unix"
)

func writeGVisorStats(t *testing.T, dir, cpu, memory string) {
	t.Helper()
	for file, data := range map[string]string{"cpu.stat": cpu, "memory.current": memory} {
		if err := os.WriteFile(filepath.Join(dir, file), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestGVisorUsageRun(t *testing.T) {
	dir := t.TempDir()
	writeGVisorStats(t, dir, "usage_usec 1234567\nuser_usec 1", "1234")
	now := time.Now()
	clock := &testClock{now: now}
	m, err := Open(dir, "test", "first", now, time.Second, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.closeFiles)
	s, err := NewGVisorSampler(m, dir, []bool{true}, nil, clock)
	if err != nil {
		t.Fatal(err)
	}
	if !s.guest.ManagedOverlayV1 {
		t.Fatal("missing overlay opt-in")
	}
	check := func(cpu uint64, status string, complete bool, mem uint64, memStatus string) {
		t.Helper()
		v := m.View().Live
		if len(v.Counters) != 1 || len(v.Gauges) != 1 {
			t.Fatalf("unexpected series: %+v", v)
		}
		c, g := v.Counters[0], v.Gauges[0]
		if c.Name != "gvisor.cpu" || c.Source != "first" || c.KnownTotal != (Uint128{Lo: cpu}) || c.Status != status || c.Complete != complete || c.Hertz != 1_000_000 {
			t.Fatalf("unexpected CPU: %+v", c)
		}
		if g.Name != "gvisor.memory" || g.Source != "first" || g.Status != memStatus || g.LastValue != mem {
			t.Fatalf("unexpected memory: %+v", g)
		}
	}
	sample := func(cpu, mem string) {
		writeGVisorStats(t, dir, cpu, mem)
		clock.now = clock.now.Add(time.Second)
		s.readExecutor(s.request.Add(1), false)()
	}
	sample("usage_usec 1234597", "4096")
	check(30000, OK, true, 4096, OK)
	sample("usage_usec 1234607", "8192")
	check(40000, OK, true, 8192, OK)
	sample("usage_usec 7\nusage_usec 8", "16384")
	check(40000, Missing, true, 16384, OK)
	sample("usage_usec 1234617", "bad")
	check(50000, OK, true, 16384, Missing)
	sample("usage_usec 1234607", "1024")
	check(50000, Invalid, false, 1024, OK)
	sample("usage_usec 1", "1024")
	check(50000, Missing, false, 1024, OK)
	sample("usage_usec 1234627", "2048")
	check(60000, OK, false, 2048, OK)
	clock.now = clock.now.Add(time.Second)
	writeGVisorStats(t, dir, "usage_usec 1234637", "4096")
	s.RetireCH(context.Background())
	check(70000, Missing, false, 4096, OK)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	m.Close(ctx, clock.now)
	n, err := Open(dir, "test", "next", clock.now, time.Second, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.closeFiles)
	next, err := NewGVisorSampler(n, dir, []bool{true}, nil, clock)
	if err != nil {
		t.Fatal(err)
	}
	writeGVisorStats(t, dir, "usage_usec 1234667", "8192")
	clock.now = clock.now.Add(time.Second)
	next.readExecutor(1, false)()
	v := n.View().Live
	if c := v.Counters[0]; c.Source != "next" || c.Complete || c.KnownTotal != (Uint128{Lo: 100000}) {
		t.Fatalf("history charged twice: %+v", c)
	}
	if g := v.Gauges[0]; g.Window.Covered != 0 || g.LastValue != 8192 {
		t.Fatalf("memory crossed epochs: %+v", g)
	}
}

func TestGVisorMissingBaseline(t *testing.T) {
	dir := t.TempDir()
	m := testManager(&faultWriter{})
	s, err := NewGVisorSampler(m, dir, []bool{false}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.readExecutor(1, false)()
	if v := m.View().Live; v.Gauges[0].ValueKnown || v.Counters[0].SourceKnown || v.Counters[0].Complete {
		t.Fatalf("missing source reported as known: %+v", v)
	}
	for i, raw := range []int{12000, 12005} {
		writeGVisorStats(t, dir, fmt.Sprintf("usage_usec %d", raw), "200")
		s.readExecutor(uint64(i+2), false)()
	}
	if c := m.View().Live.Counters[0]; c.Complete || c.KnownTotal != (Uint128{Lo: 5000}) {
		t.Fatalf("prefix charged without baseline: %+v", c)
	}
	s.missing(2, 4, time.Now())
	v := m.View().Live
	if len(v.Gauges) != 2 || v.Gauges[0].Status != OK || v.Gauges[1].Name != "filesystem.root" {
		t.Fatalf("Guest error affected cgroup: %+v", v)
	}
	s.missing(0, 5, time.Now().Add(time.Second))
	if v := m.View().Live; v.Gauges[0].Status != Missing || v.Counters[0].Status != Missing {
		t.Fatalf("runtime timeout not reflected: %+v", v)
	}
}

func TestGVisorManagedFilesystemUsage(t *testing.T) {
	number := func(n uint64) *uint64 { return &n }
	for _, tc := range []struct {
		name            string
		gvisor, overlay bool
		typ             uint64
		status, want    string
	}{
		{"KVM", false, false, unix.EXT4_SUPER_MAGIC, OK, OK},
		{"KVM rejects overlay", false, false, unix.OVERLAYFS_SUPER_MAGIC, OK, Invalid},
		{"single", true, false, unix.EXT4_SUPER_MAGIC, OK, OK},
		{"overlay", true, true, unix.OVERLAYFS_SUPER_MAGIC, OK, OK},
		{"single rejects overlay", true, false, unix.OVERLAYFS_SUPER_MAGIC, OK, Invalid},
		{"overlay rejects single", true, true, unix.EXT4_SUPER_MAGIC, OK, Invalid},
		{"old Guest", true, true, 0, Unsupported, Unsupported},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := testManager(&faultWriter{})
			s := &Sampler{m: m, epoch: "test", disks: []string{"root"}, sources: map[string]string{}}
			if tc.gvisor {
				s.gvisor = &gvisorSource{overlay: []bool{tc.overlay}}
			}
			f := proto.UsageFilesystem{Disk: "root", Incarnation: "source", Type: &tc.typ,
				Blocks: number(17), BFree: number(9), BlockSize: number(4096), FragmentSize: number(1024),
				UsageReadState: proto.UsageReadState{Status: tc.status}}
			w := guestlink.UsageWindow{Response: proto.UsageResponse{Filesystems: []proto.UsageFilesystem{f}}}
			s.applyFilesystems(w, 1, 1)
			g := m.View().Live.Gauges[0]
			if g.Status != tc.want || (g.ValueKnown != (tc.want == OK)) || (g.ValueKnown && g.LastValue != 8192) {
				t.Fatalf("%+v", g)
			}
			if tc.want != OK {
				return
			}
			w.Response.Filesystems[0].Incarnation = "changed"
			s.applyFilesystems(w, 2, 2)
			if got := m.View().Live.Gauges[0].Status; got != Invalid {
				t.Fatalf("changed incarnation accepted: %s", got)
			}
		})
	}
}

func TestGVisorLegacyFullGaugeHistory(t *testing.T) {
	for _, valid := range []bool{false, true} {
		m := testManager(&faultWriter{})
		for _, name := range []string{"guest.memory", "ch.rss_anon", "ch.rss_file", "sandbox_ctl.rss_anon", "sandbox_ctl.rss_file", "filesystem.root", "filesystem.disk-0", "filesystem.disk-1", "filesystem.disk-2", "filesystem.disk-3", "filesystem.disk-4", "filesystem.disk-5", "filesystem.disk-6", "filesystem.disk-7"} {
			status := OK
			if name == "guest.memory" && !valid {
				status = Invalid
			}
			if err := m.Gauge(name, "old", 1, 1, 4096, status, 0); err != nil {
				t.Fatal(err)
			}
		}
		m.saved = &Record{Snapshot: m.live.clone()}
		m.live.newRun("new", time.Now(), time.Second, time.Minute)
		s, err := NewGVisorSampler(m, t.TempDir(), make([]bool, 9), nil, nil)
		if (err != nil) != valid {
			t.Fatalf("valid=%v result %v", valid, err)
		}
		if s != nil {
			s.readExecutor(1, false)()
			if len(m.live.Gauges) != MaxGauges || m.live.Gauges[MaxGauges-1].Name != "gvisor.memory" {
				t.Fatalf("gauge lost: %+v", m.live)
			}
		}
		if len(m.saved.Snapshot.Gauges) != MaxGauges || m.saved.Snapshot.Gauges[0].Name != "guest.memory" {
			t.Fatal("saved record changed")
		}
	}
}

func TestKVMCapacityAfterGVisor(t *testing.T) {
	for _, tc := range []struct {
		name         string
		disks, vcpus int
		full         bool
	}{
		{"fits", 8, MaxCounters - 4, false},
		{"gauges", 9, 1, true},
		{"counters", 1, MaxCounters - 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := testManager(&faultWriter{})
			for _, name := range []string{"gvisor.memory", "sandbox_ctl.rss_anon", "sandbox_ctl.rss_file", "filesystem.root"} {
				if err := m.Gauge(name, "old", 1, 1, 4096, OK, 0); err != nil {
					t.Fatal(err)
				}
			}
			for i := 0; i < tc.disks-1; i++ {
				if err := m.Gauge(fmt.Sprintf("filesystem.disk-%d", i), "old", 1, 1, 4096, OK, 0); err != nil {
					t.Fatal(err)
				}
			}
			if err := m.Counter("gvisor.cpu", "old", 1, 1_000_000, true); err != nil {
				t.Fatal(err)
			}
			m.saved = &Record{Snapshot: m.live.clone()}
			m.live.newRun("new", time.Now(), time.Second, time.Minute)
			s, err := NewSampler(m, tc.vcpus, tc.disks, nil, nil, nil)
			if (err != nil) != tc.full || (s == nil) != tc.full {
				t.Fatalf("capacity error = %v, want rejection = %v", err, tc.full)
			}
			for _, snap := range []Snapshot{m.live, m.saved.Snapshot} {
				if len(snap.Gauges) != 3+tc.disks || snap.Gauges[0].Name != "gvisor.memory" ||
					len(snap.Counters) != 1 || snap.Counters[0].Name != "gvisor.cpu" {
					t.Fatal("lost existing gVisor history")
				}
			}
		})
	}
}
