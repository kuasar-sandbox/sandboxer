package resctl

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

// gvisorMemory is protected by MemoryController's mutation gate. The process
// owns its full static reservation throughout. Only memory.high changes, and
// it applies to the aggregate Sentry tree, not to individual guest services.
type gvisorMemory struct {
	max    uint64
	events [3]uint64 // memory.events high, oom, oom_kill
}

// NewGVisorMemoryController uses the dedicated group's LocalPath. It admits
// full capacity at cold start and restore and starts pressure sampling with
// the normal StartCold or StartRestore(ctx, 0) report barrier.
func NewGVisorMemoryController(opts MemoryControllerOptions) (*MemoryController, error) {
	if opts.CgroupPath == "" {
		return nil, errors.New("gvisor requires a dedicated cgroup v2 path")
	}
	if err := requireUnifiedHierarchy(opts.CgroupPath); err != nil {
		return nil, err
	}
	return newGVisorController(opts)
}

func newGVisorController(opts MemoryControllerOptions) (*MemoryController, error) {
	if opts.Config == nil || opts.Config.Resources.Control.Controller != "" || opts.Reservation != nil || opts.Balloon != nil {
		return nil, errors.New("gvisor requires static memory without a balloon or node reservation")
	}
	// Supplying a runtime-created leaf must not alter the portable config.
	effective := *opts.Config
	effective.Resources.Control.CgroupPath = opts.CgroupPath
	opts.Config = &effective
	if opts.InitialBudget == 0 {
		cap, err := effective.CapacityMemoryBytes()
		if err != nil {
			return nil, err
		}
		opts.InitialBudget = cap
	}
	m, err := NewMemoryController(opts)
	if err != nil {
		return nil, err
	}
	maxBytes, overflow := saturatingAdd(m.capacity, m.overhead)
	if overflow {
		return nil, ErrMemoryOverflow
	}
	m.gvisor = &gvisorMemory{max: maxBytes}
	if err := m.verifyGVisorLimit(); err != nil {
		return nil, err
	}
	if _, err := readHostMemoryCurrent(m.cgroupPath); err != nil {
		return nil, err
	}
	if m.state.HostMemoryHigh, err = m.gvisorHigh(); err != nil {
		return nil, err
	}
	if m.gvisor.events, err = m.gvisorEvents(); err != nil {
		return nil, err
	}
	return m, nil
}

// Missing, duplicate, or malformed values cannot be interpreted as zero
// pressure. Read the hierarchical events file so descendant charges count.
func readGVisorCounters(path, name string, keys ...string) ([]uint64, error) {
	b, err := os.ReadFile(filepath.Join(path, name))
	if err != nil {
		return nil, err
	}
	values := make([]uint64, len(keys))
	for i, key := range keys {
		seen := false
		for line := range strings.SplitSeq(string(b), "\n") {
			fields := strings.Fields(line)
			if len(fields) == 0 || fields[0] != key {
				continue
			}
			if len(fields) != 2 || seen {
				return nil, fmt.Errorf("invalid %s counter %s", name, key)
			}
			v, err := strconv.ParseUint(fields[1], 10, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid %s counter %s: %w", name, key, err)
			}
			values[i], seen = v, true
		}
		if !seen {
			return nil, fmt.Errorf("missing %s counter %s", name, key)
		}
	}
	return values, nil
}

func (m *MemoryController) gvisorEvents() ([3]uint64, error) {
	values, err := readGVisorCounters(m.cgroupPath, "memory.events", "high", "oom", "oom_kill")
	if err != nil {
		return [3]uint64{}, err
	}
	return [3]uint64(values), nil
}

func (m *MemoryController) verifyGVisorLimit() error {
	b, err := os.ReadFile(filepath.Join(m.cgroupPath, "memory.max"))
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(b)) != strconv.FormatUint(m.gvisor.max, 10) {
		return fmt.Errorf("gvisor memory.max=%q, expected capacity plus overhead %d", strings.TrimSpace(string(b)), m.gvisor.max)
	}
	return nil
}

func (m *MemoryController) gvisorHigh() (uint64, error) {
	b, err := os.ReadFile(filepath.Join(m.cgroupPath, "memory.high"))
	if err != nil {
		return 0, err
	}
	s := strings.TrimSpace(string(b))
	if s == "max" {
		return m.gvisor.max, nil
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil || n > m.gvisor.max {
		return 0, fmt.Errorf("invalid gvisor memory.high=%q", s)
	}
	return n, nil
}

func (m *MemoryController) gvisorBudget(report proto.MemReport) (MemoryBudget, error) {
	if report.Epoch == 0 || report.Seq == 0 || report.MemTotalBytes != m.capacity ||
		report.MemAvailableBytes != report.MemFreeBytes || report.MemAvailableBytes > m.capacity {
		return MemoryBudget{}, errors.New("gvisor memory report requires fixed capacity and MemAvailable equal to MemFree")
	}
	// Sentry reports the full capacity even under a reduced host watermark.
	// Never count guest Cached as reclaimable or subtract free from a soft target.
	return CalculateMemoryBudget(m.capacity, m.headroom, 0, m.capacity, report.MemAvailableBytes)
}

func (m *MemoryController) reconcileGVisor(ctx context.Context, report *proto.MemReport, pressure bool) error {
	release, err := m.acquireMutation(ctx)
	if err != nil {
		return err
	}
	defer release()
	lock, err := lockMemoryHigh(ctx, m.cgroupPath)
	if err != nil {
		return err
	}
	defer lock.Close()
	events, err := m.gvisorEvents()
	if err != nil {
		return err
	}
	old := m.gvisor.events
	for i, n := range events {
		if n < old[i] {
			return errors.New("gvisor memory.events counter regressed")
		}
	}
	pressure = pressure || events != old
	if report == nil && !pressure {
		return nil
	}
	if err := m.verifyGVisorLimit(); err != nil {
		return err
	}
	current, err := readHostMemoryCurrent(m.cgroupPath)
	if err != nil {
		return err
	}
	high, err := m.gvisorHigh()
	if err != nil {
		return err
	}
	target, demand := m.state.TargetBudget, m.state.DemandMemory
	if report != nil {
		budget, err := m.gvisorBudget(*report)
		if err != nil {
			return err
		}
		demand = budget.DemandMemory
		m.state.ReportEpoch, m.state.ReportSeq = report.Epoch, report.Seq
		m.state.GuestMemAvailable, m.state.GuestMemFree = report.MemAvailableBytes, report.MemFreeBytes
		m.state.GuestCached, m.state.GuestAnonPages = report.CachedBytes, report.AnonPagesBytes
		m.state.GuestSReclaimable = report.SReclaimableBytes
		m.state.DemandMemory, m.state.RequestedBudget = demand, budget.RequestedBudget
		m.initialObservationPending = false
		if budget.RequestedBudget >= m.pressureFloor {
			m.pressureLowSeq = 0
		}
		if budget.RequestedBudget > target {
			target = budget.RequestedBudget
		} else if !pressure {
			if m.shrinkReportSuperseded(report.Seq) {
				return nil
			}
			if m.pressureFloor != 0 && budget.RequestedBudget < m.pressureFloor {
				if m.pressureLowSeq == 0 {
					m.pressureLowSeq = report.Seq
					return nil
				}
				m.pressureFloor, m.pressureLowSeq = 0, 0
			}
			if next, ok := NextShrinkTarget(m.capacity, m.capacity-target, target, budget.RequestedBudget); ok {
				target = BudgetFromTarget(m.capacity, next)
			}
		}
	}
	result, err := CalculateMemoryHigh(m.capacity, m.overhead, target, demand, m.ratio, current)
	if err != nil {
		return err
	}
	next := result.HostMemoryHigh
	if pressure {
		target = stepGVisorLimit(m.state.TargetBudget, m.capacity)
		target = max(target, m.state.RequestedBudget)
		next = max(next, stepGVisorLimit(high, m.gvisor.max))
		if events[1] != old[1] || events[2] != old[2] {
			m.logf("gvisor cgroup OOM counters changed oom=%d oom_kill=%d", events[1], events[2])
			target, next = m.capacity, m.gvisor.max
		}
	} else if next < high {
		// A single report can lower the watermark by at most one step, and must
		// leave room for the charged working set plus one step of new allocation.
		floor := stepGVisorLimit(current, m.gvisor.max)
		if floor >= high || m.shrinkReportSuperseded(report.Seq) {
			return nil
		}
		next = max(next, floor, high-min(high, resource.MemoryStep))
	}
	// The kernel stores memory.high in pages. Round up so a floor is never
	// weakened by the write. Count neither a write nor its readback as reclaim.
	page := uint64(os.Getpagesize())
	if r := next % page; r != 0 {
		var overflow bool
		next, overflow = saturatingAdd(next, page-r)
		if overflow {
			return ErrMemoryOverflow
		}
	}
	if next > m.gvisor.max {
		return errors.New("gvisor watermark exceeds memory.max")
	}
	if next != high {
		if err := writeCgFile(m.cgroupPath, "memory.high", strconv.FormatUint(next, 10)); err != nil {
			return err
		}
		got, err := m.gvisorHigh()
		if err != nil {
			return err
		}
		if got != next {
			return fmt.Errorf("gvisor memory.high readback %d, expected %d", got, next)
		}
	}
	if pressure {
		m.pressureFloor, m.pressureLowSeq = target, 0
	}
	m.gvisor.events = events
	m.state.HostMemoryHigh = next
	m.state.TargetBudget = target
	return nil
}

func stepGVisorLimit(n, ceiling uint64) uint64 {
	next, _ := saturatingAdd(n, resource.MemoryStep)
	return min(next, ceiling)
}

// Caller holds BeginSnapshot. Reserve the full working-set ceiling on restore
// even when the previous execution happened to be below its soft threshold.
func (m *MemoryController) captureGVisor() (MemoryControllerState, error) {
	if err := m.verifyGVisorLimit(); err != nil {
		return MemoryControllerState{}, err
	}
	high, err := m.gvisorHigh()
	if err != nil {
		return MemoryControllerState{}, err
	}
	if _, err := readHostMemoryCurrent(m.cgroupPath); err != nil {
		return MemoryControllerState{}, err
	}
	if _, err := m.gvisorEvents(); err != nil {
		return MemoryControllerState{}, err
	}
	result := m.state
	result.HostMemoryHigh = high
	return result, nil
}
