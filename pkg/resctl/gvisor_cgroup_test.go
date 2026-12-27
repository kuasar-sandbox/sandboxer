package resctl

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"golang.org/x/sys/unix"
)

// Exercise the kernel limits and ownership of a private leaf. Never enable
// controllers, move processes, or write limits on an existing host group.
func TestGVisorPrivateCgroupStaticPolicy(t *testing.T) {
	const root = "/sys/fs/cgroup"
	if err := unix.Access(root, unix.W_OK); err != nil {
		t.Skipf("writable cgroup v2 required: %v", err)
	}
	b, err := os.ReadFile(root + "/cgroup.subtree_control")
	controllers := strings.Fields(string(b))
	if err != nil || !slices.Contains(controllers, "cpu") || !slices.Contains(controllers, "memory") {
		t.Skip("cgroup v2 with CPU and memory controllers required")
	}

	cfg := &config.SandboxConfig{Resources: config.ResourcesConfig{
		Capacity:      config.CapacityConfig{CPU: 2, Memory: "1GiB"},
		Allocatable:   config.AllocatableConfig{CPU: 0.5, Memory: "256MiB"},
		Overhead:      &config.OverheadConfig{Memory: "48MiB"},
		WatermarkHigh: &config.WatermarkHighConfig{Ratio: 0.75},
	}}
	cg, err := SetupGVisorCgroup(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cg.Cleanup(); err != nil {
			t.Error(err)
		}
		if _, err := os.Stat(cg.Path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("private cgroup still present after cleanup: %s, err=%v", cg.Path, err)
		}
	})
	if !cg.Active() || !cg.owned || cfg.Resources.Control.CgroupPath != "" {
		t.Fatal("expected an owned cgroup without changing the host binding")
	}
	check := func(file, want string) {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(cg.LocalPath(), file))
		if err != nil || strings.TrimSpace(string(data)) != want {
			t.Fatalf("%s=%q, want %q, err=%v", file, data, want, err)
		}
	}
	check("cpu.max", "200000 100000")
	check("cpu.weight", "50")
	check("memory.max", strconv.Itoa(1072<<20))
	m, err := NewGVisorMemoryController(MemoryControllerOptions{Config: cfg, CgroupPath: cg.LocalPath()})
	if err != nil {
		t.Fatal(err)
	}
	for seq := uint64(1); seq <= 20; seq++ {
		if err := m.processReportLocked(t.Context(), gvisorReport(seq, 96<<20)); err != nil {
			t.Fatal(err)
		}
	}
	// Demand 96 MiB + 0.75 of the settled 448 - 96 MiB headroom + 48 MiB overhead.
	check("memory.high", strconv.Itoa(408<<20))
}
