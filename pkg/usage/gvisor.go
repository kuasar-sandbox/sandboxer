package usage

import (
	"errors"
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
	if err := s.checkGVisorCapacity(); err != nil {
		m.closeFiles()
		return nil, err
	}
	return s, nil
}

// The v1 history may already contain KVM series or legacy gVisor records.
// Never start with too few slots to record this topology. The old gVisor
// memory probe could only emit invalid observations. Its placeholder can
// give up a slot when all eight data disks are present; saved records stay
// untouched, and a gauge with any measured value or coverage is retained.
func (s *Sampler) checkGVisorCapacity() error {
	m := s.m // exclusively owned until Start
	gauges := map[string]bool{"gvisor.memory": true, "sandbox_ctl.rss_anon": true, "sandbox_ctl.rss_file": true}
	for _, disk := range s.disks {
		gauges["filesystem."+disk] = true
	}
	for _, g := range m.live.Gauges {
		gauges[g.Name] = true
	}
	if len(gauges) > MaxGauges && m.saved != nil {
		for i, g := range m.saved.Snapshot.Gauges {
			if g.Name == "guest.memory" && g.Status != OK && !g.ValueKnown && g.LastValue == 0 &&
				g.Window.Samples == 0 && g.CoveredTotal == 0 && g.IntegralTotal == (Uint128{}) {
				m.live.Gauges = slices.Delete(m.live.Gauges, i, i+1)
				delete(gauges, g.Name)
				break
			}
		}
	}
	counters := map[string]bool{"gvisor.cpu": true, "sandbox_ctl.cpu": true}
	for _, c := range m.live.Counters {
		counters[c.Name] = true
	}
	if len(gauges) > MaxGauges || len(counters) > MaxCounters {
		return errors.New("usage: existing history has no room for gvisor metrics")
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
