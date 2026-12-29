package usage

import (
	"errors"
	"fmt"
	"slices"

	"github.com/kuasar-sandbox/sandboxer/pkg/guestlink"
	"github.com/kuasar-sandbox/sandboxer/pkg/resctl"
)

// A run owns one pinned, dedicated v2 cgroup. Even an initially empty
// operator-supplied group can have CPU charged to a previous execution.
type gvisorSource struct {
	path     string
	baseline *uint64
	overlay  []bool
}

// NewGVisorSampler must run before the first process enters the pinned
// cgroup. sandbox-ctl has its own proc counters outside this group.
func NewGVisorSampler(m *Manager, path string, overlay []bool, host *guestlink.HostClient, clock Clock) (*Sampler, error) {
	// No vCPU threads are sampled. Only sandbox-ctl uses the proc reader.
	s, err := newSampler(m, 1, len(overlay), host, nil, clock, newProcReader)
	if err != nil {
		return nil, err
	}
	if path == "" {
		m.closeFiles()
		return nil, errors.New("usage: gvisor requires a dedicated cgroup")
	}
	cpu, _ := resctl.ReadGVisorUsage(path)
	s.gvisor = &gvisorSource{path: path, baseline: cpu, overlay: slices.Clone(overlay)}
	s.guest.ManagedOverlayV1 = true
	if err := s.checkCapacity(); err != nil {
		m.closeFiles()
		return nil, err
	}
	return s, nil
}

// A cold launch may change executor while retaining the same v1 history.
// Check the union before sampling so a missing slot cannot silently drop
// the first observations of a new series.
func (s *Sampler) checkCapacity() error {
	m := s.m // exclusively owned until Start
	if len(m.live.Gauges) == 0 && len(m.live.Counters) == 0 {
		return nil // newSampler already bounded this topology
	}
	gauges := map[string]bool{"sandbox_ctl.rss_anon": true, "sandbox_ctl.rss_file": true}
	counters := map[string]bool{"sandbox_ctl.cpu": true}
	if s.gvisor != nil {
		gauges["gvisor.memory"] = true
		counters["gvisor.cpu"] = true
	} else {
		gauges["ch.rss_anon"], gauges["ch.rss_file"], gauges["guest.memory"] = true, true, true
		counters["ch.cpu"], counters["guest.cpu"] = true, true
		for cpu := 0; cpu < s.proc.vcpuCount; cpu++ {
			counters[fmt.Sprintf("guest.vcpu.%d", cpu)] = true
		}
	}
	for _, disk := range s.disks {
		gauges["filesystem."+disk] = true
	}
	for _, g := range m.live.Gauges {
		gauges[g.Name] = true
	}
	// Legacy gVisor could only report invalid guest.memory. Reclaim its
	// unused placeholder only for gVisor, preserving saved records and
	// any gauge with a measured value or coverage.
	if s.gvisor != nil && len(gauges) > MaxGauges && m.saved != nil {
		for i, g := range m.saved.Snapshot.Gauges {
			if g.Name == "guest.memory" && g.Status != OK && !g.ValueKnown && g.LastValue == 0 &&
				g.Window.Samples == 0 && g.CoveredTotal == 0 && g.IntegralTotal == (Uint128{}) {
				m.live.Gauges = slices.Delete(m.live.Gauges, i, i+1)
				delete(gauges, g.Name)
				break
			}
		}
	}
	for _, c := range m.live.Counters {
		counters[c.Name] = true
	}
	if len(gauges) > MaxGauges || len(counters) > MaxCounters {
		return errors.New("usage: existing history has no room for executor metrics")
	}
	return nil
}

func (s *Sampler) readExecutor(id uint64, final bool) func() {
	g := s.gvisor
	if g == nil {
		return s.readProcess(s.pid, "ch", id, final)
	}
	start := s.clock.Now()
	cpu, memory := resctl.ReadGVisorUsage(g.path)
	end := s.clock.Now()
	width := end.Sub(start)
	at := start.Add(width / 2).Sub(s.start).Nanoseconds()
	return func() {
		// If we missed the pre-spawn baseline, the first accepted reading
		// establishes one without charging old CPU. The prefix is unknown.
		switch {
		case cpu == nil:
			s.m.CounterMissing("gvisor.cpu", final || g.baseline == nil)
		case g.baseline == nil:
			_ = s.m.Counter("gvisor.cpu", s.epoch, *cpu, 1_000_000, false)
		case *cpu < *g.baseline:
			s.m.CounterMissing("gvisor.cpu", true)
		default:
			_ = s.m.Counter("gvisor.cpu", s.epoch, *cpu-*g.baseline, 1_000_000, true)
		}
		if memory == nil {
			_ = s.m.Gauge("gvisor.memory", s.epoch, id, at, 0, Missing, width)
		} else {
			_ = s.m.Gauge("gvisor.memory", s.epoch, id, at, *memory, OK, width)
		}
	}
}
