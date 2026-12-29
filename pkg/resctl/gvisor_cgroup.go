package resctl

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"golang.org/x/sys/unix"
)

// SetupGVisorCgroup places the Sentry and its helpers in one dedicated v2
// group. sandbox-ctl stays outside it. An explicit path or FD is operator
// owned. Without either, allocate a private leaf in the host's unified
// hierarchy. Never modify controller delegation or join an existing group
// as a fallback when creation fails.
func SetupGVisorCgroup(cfg *config.SandboxConfig) (*CgroupController, error) {
	if cfg == nil || cfg.Resources.Control.Controller != "" {
		return nil, errors.New("gvisor requires a local static resource allocation")
	}
	effective := *cfg
	control := &effective.Resources.Control
	owned := control.CgroupPath == ""
	if owned {
		if control.CgroupFD != 0 {
			return nil, errors.New("gvisor cgroup descriptor requires an explicit path")
		}
		const root = "/sys/fs/cgroup"
		if err := requireUnifiedHierarchy(root); err != nil {
			return nil, err
		}
		dir, err := os.MkdirTemp(root, "kuasar-gvisor-")
		if err != nil {
			return nil, fmt.Errorf("create dedicated gvisor cgroup (or supply resources.control.cgroup_path): %w", err)
		}
		control.CgroupPath = dir
		defer func() {
			if owned {
				_ = unix.Rmdir(dir)
			}
		}()
	}
	limits, err := BuildCgroupConfig(&effective)
	if err != nil {
		return nil, err
	}
	// Pin the validated target before writing even one limit. Inherited
	// descriptors, when present, remain the authority across path replacement.
	if limits.FD == 0 {
		if !filepath.IsAbs(limits.Path) {
			return nil, errors.New("gvisor cgroup requires an absolute path")
		}
		fd, err := unix.Open(limits.Path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return nil, fmt.Errorf("open dedicated gvisor cgroup: %w", err)
		}
		defer unix.Close(fd)
		limits.FD = fd
	}
	if limits.FD < 3 {
		return nil, errors.New("invalid gvisor cgroup descriptor")
	}
	path := fmt.Sprintf("/proc/self/fd/%d", limits.FD)
	if err := requireUnifiedHierarchy(path); err != nil {
		return nil, err
	}
	events, err := readGVisorCounters(path, "cgroup.events", "populated")
	if err != nil {
		return nil, err
	}
	if events[0] != 0 {
		return nil, errors.New("gvisor requires an empty, dedicated cgroup")
	}
	cg, err := SetupCgroup(limits)
	if err != nil {
		return nil, fmt.Errorf("configure gvisor cgroup: %w", err)
	}
	cg.owned = owned
	owned = false
	return cg, nil
}

// ReadGVisorUsage observes a pinned v2 cgroup. An unreadable or malformed
// source is independently absent. Never substitute zero for a missing read.
func ReadGVisorUsage(path string) (cpuUsec, memoryBytes *uint64) {
	if path == "" {
		return nil, nil
	}
	if v, err := readGVisorCounters(path, "cpu.stat", "usage_usec"); err == nil {
		cpuUsec = &v[0]
	}
	if current, err := readHostMemoryCurrent(path); err == nil {
		memoryBytes = &current
	}
	return
}

func requireUnifiedHierarchy(path string) error {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return fmt.Errorf("check gvisor cgroup: %w", err)
	}
	if st.Type != unix.CGROUP2_SUPER_MAGIC {
		return errors.New("gvisor requires the cgroup v2 filesystem")
	}
	return nil
}

func (c *CgroupController) removeOwnedGroup() error {
	// Never remove an operator-owned or replacement directory. rmdir rejects
	// surviving descendants and tasks, including a still-live Sentry.
	pinned, err := c.target.Stat()
	if err != nil {
		return err
	}
	current, err := os.Lstat(c.Path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !os.SameFile(current, pinned) {
		return errors.New("refusing to remove a replaced gvisor cgroup")
	}
	if err := unix.Rmdir(c.Path); err != nil {
		return fmt.Errorf("remove gvisor cgroup %s: %w", c.Path, err)
	}
	return nil
}
