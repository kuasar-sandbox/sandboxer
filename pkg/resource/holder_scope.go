package resource

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const HolderSlice = "sandbox-holder.slice"

func HolderScopePath(cid string) string {
	if !ValidClientID(cid) {
		return ""
	}
	return filepath.Join("/sys/fs/cgroup/sandbox.slice", HolderSlice, "kuasar-holder-"+cid+".scope")
}

// ProcessCgroup uses the shared host process/cgroup namespace required by the
// instance protocol. A non-unified hierarchy cannot establish this contract.
func ProcessCgroup(pid int) (string, error) {
	if pid <= 0 {
		return "", errors.New("resource: invalid scope process")
	}
	body, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", pid))
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(strings.TrimSpace(string(body)), "\n") {
		if !strings.HasPrefix(line, "0::/") {
			continue
		}
		path := strings.TrimPrefix(line, "0::")
		if filepath.Clean(path) != path {
			return "", errors.New("resource: invalid cgroup path")
		}
		return filepath.Join("/sys/fs/cgroup", path), nil
	}
	return "", errors.New("resource: unified host cgroup is required")
}

func WithinScope(scope, path string) bool {
	if scope == "" || !filepath.IsAbs(scope) || filepath.Clean(scope) != scope || !filepath.IsAbs(path) {
		return false
	}
	rel, err := filepath.Rel(scope, path)
	return err == nil && (rel == "." || filepath.IsLocal(rel))
}

// RuntimeCleanupScope identifies the dedicated systemd run unit that covers
// both its ctl/ parent and vmm/ child. Capture checks this before freezing;
// arbitrary shared host cgroups are not accepted as a cleanup boundary.
func RuntimeCleanupScope(vmm string) (string, error) {
	root := filepath.Dir(vmm)
	if filepath.Base(vmm) != "vmm" || !strings.HasSuffix(filepath.Base(root), ".service") {
		return "", errors.New("resource: capture requires a dedicated delegated run scope")
	}
	self, err := ProcessCgroup(os.Getpid())
	if err != nil {
		return "", err
	}
	if !WithinScope(root, self) {
		return "", errors.New("resource: runtime is outside its cleanup scope")
	}
	return root, nil
}

// DetachHolder moves only this already-accounted process into an independent
// transient scope. systemd owns the cgroup hierarchy; success is verified from
// the actual process path, not inferred from accepting a D-Bus start job.
// See https://www.freedesktop.org/software/systemd/man/org.freedesktop.systemd1.html
func DetachHolder(ctx context.Context, a ClientAccount) error {
	self, err := IdentifyProcess(os.Getpid())
	if err != nil {
		return err
	}
	if a.Validate() != nil || a.Role != RoleHolder || a.Phase != PhaseActive || a.SplitSource == "" || a.Process != self {
		return errors.New("resource: Split must commit before holder separation")
	}
	return detachHolderScope(ctx, a.ClientID, self.PID)
}

// DetachUnmanagedHolder separates a content-only child launched inside a
// delegated runtime unit. Standalone shells are already independent via Setsid.
func DetachUnmanagedHolder(ctx context.Context, cid string) error {
	path, err := ProcessCgroup(os.Getpid())
	if err != nil {
		return err
	}
	for dir := path; dir != "/sys/fs/cgroup" && dir != "/"; dir = filepath.Dir(dir) {
		if (filepath.Base(dir) == "ctl" || filepath.Base(dir) == "vmm") && strings.HasSuffix(filepath.Base(filepath.Dir(dir)), ".service") {
			return detachHolderScope(ctx, cid, os.Getpid())
		}
	}
	return nil
}

func detachHolderScope(ctx context.Context, cid string, pid int) error {
	if !ValidClientID(cid) {
		return errors.New("resource: invalid holder CID")
	}
	want := HolderScopePath(cid)
	path, err := ProcessCgroup(pid)
	if err != nil {
		return err
	}
	if path == want {
		return nil
	}
	unit := "kuasar-holder-" + cid + ".scope"
	cmd := exec.CommandContext(ctx, "busctl", "--system", "--timeout=10s", "call", "org.freedesktop.systemd1", "/org/freedesktop/systemd1", "org.freedesktop.systemd1.Manager", "StartTransientUnit", "ssa(sv)a(sa(sv))", unit, "fail", "4",
		"PIDs", "au", "1", strconv.Itoa(pid), "Slice", "s", HolderSlice, "Description", "s", "Kuasar immutable content holder "+cid, "CollectMode", "s", "inactive-or-failed", "0")
	output, callErr := cmd.CombinedOutput()
	if path, err = ProcessCgroup(pid); err == nil && path == want {
		return nil
	}
	if callErr != nil {
		return fmt.Errorf("resource: separate holder scope: %w: %s", callErr, strings.TrimSpace(string(output)))
	}
	for {
		path, err = ProcessCgroup(pid)
		if err != nil {
			return err
		}
		if path == want {
			return nil
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
