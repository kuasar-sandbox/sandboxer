package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"golang.org/x/sys/unix"
)

// The runner owns both the backend and the VMM for the lifetime of one
// service. A builder, a standalone cgroup path or an FD alone cannot grant
// exclusive control of the freezer.
var runnerVMMPath = regexp.MustCompile(`^/sandbox\.slice/sandbox-runner\.slice/[^/@]+@[^/@]+\.service/vmm$`)

func hasControlLine(path, line string) bool {
	b, err := os.ReadFile(path)
	return err == nil && strings.Contains("\n"+string(b), "\n"+line+"\n")
}

func runnerOwnsVMM(proc, rel string, parent, pid int) bool {
	if parent <= 1 || pid <= 1 || !runnerVMMPath.MatchString(rel) {
		return false
	}
	ctl := "0::" + filepath.Dir(rel) + "/ctl"
	return hasControlLine(proc+"/self/cgroup", ctl) &&
		hasControlLine(proc+"/"+strconv.Itoa(parent)+"/cgroup", ctl) &&
		hasControlLine(proc+"/"+strconv.Itoa(pid)+"/cgroup", "0::"+rel)
}

func exclusiveVMMLeaf(proc, leaf string, pid int) bool {
	if !hasControlLine(leaf+"/cgroup.type", "domain") || !hasControlLine(leaf+"/cgroup.stat", "nr_descendants 0") {
		return false
	}
	members, err := os.ReadFile(leaf + "/cgroup.procs")
	if err != nil {
		return false
	}
	found := false
	for _, id := range bytes.Fields(members) {
		p, err := strconv.Atoi(string(id))
		if err != nil || p <= 0 {
			return false
		}
		if p == pid {
			found = true
			continue
		}
		// KVM can also place a kvm-nx-lpage-recovery worker here.
		// A process name alone cannot distinguish a kernel thread.
		status, err := os.ReadFile(proc + "/" + string(id) + "/status")
		if err != nil || !bytes.HasPrefix(status, []byte("Name:\tkvm-")) || !bytes.Contains(status, []byte("\nKthread:\t1\n")) {
			return false
		}
	}
	return found
}

func throttleWakeAllowed(root, leaf string) bool {
	// The actual hierarchy root has no freezer. A subtree mount can
	// conceal an active ancestor policy.
	if _, err := os.Stat(root + "/cgroup.freeze"); !errors.Is(err, os.ErrNotExist) {
		return false
	}
	for dir := leaf; dir != root; dir = filepath.Dir(dir) {
		if dir == filepath.Dir(dir) || !hasControlLine(dir+"/memory.high", "max") ||
			!hasControlLine(dir+"/cgroup.freeze", "0") || !hasControlLine(dir+"/cgroup.events", "frozen 0") {
			return false
		}
		// Kernels without the swap controller omit memory.swap.high.
		swap, err := os.ReadFile(dir + "/memory.swap.high")
		if !errors.Is(err, os.ErrNotExist) && (err != nil || string(swap) != "max\n") {
			return false
		}
	}
	return true
}

// wakeThrottledVMM is called at most once under the lifecycle lock after
// observing an actual mem_cgroup_handle_over_high sleep. Unavailable or
// ambiguous ownership falls back to passive observation. An unconfirmed
// thaw must instead terminate this run.
func wakeThrottledVMM(ctx context.Context, group *os.File, pid int, startTime uint64) (attempted bool, err error) {
	if group == nil || startTime == 0 || ctx.Err() != nil {
		return false, nil
	}
	var fs unix.Statfs_t
	if unix.Fstatfs(int(group.Fd()), &fs) != nil || fs.Type != unix.CGROUP2_SUPER_MAGIC {
		return false, nil
	}
	const root = "/sys/fs/cgroup"
	pinned := fmt.Sprintf("/proc/self/fd/%d", group.Fd())
	leaf, err := os.Readlink(pinned)
	rel, ok := strings.CutPrefix(leaf, root)
	if err != nil || !ok || !runnerOwnsVMM("/proc", rel, os.Getppid(), pid) {
		return false, nil
	}
	freeze, err := os.OpenFile(pinned+"/cgroup.freeze", os.O_WRONLY, 0)
	if err != nil {
		return false, nil
	}
	defer freeze.Close()
	// Reserve the readback handles too. A tight descriptor limit must
	// disable the optimization before the first write.
	thaw, err := os.OpenFile(pinned+"/cgroup.freeze", os.O_RDWR, 0)
	if err != nil {
		return false, nil
	}
	defer thaw.Close()
	events, err := os.Open(pinned + "/cgroup.events")
	if err != nil {
		return false, nil
	}
	defer events.Close()

	if !throttleWakeAllowed(root, leaf) || !exclusiveVMMLeaf("/proc", pinned, pid) {
		return false, nil
	}
	named, err := os.Stat(leaf)
	locked, lockErr := group.Stat()
	start, startErr := memorycheckpoint.ProcessStartTime(pid)
	if err != nil || lockErr != nil || !os.SameFile(named, locked) || startErr != nil || start != startTime {
		return false, nil
	}
	thawed := func() bool { return vmmThawed(thaw, events) }
	if !thawed() {
		return false, nil
	}
	return pulseVMMFreezer(ctx, freeze, thaw, thawed)
}

func vmmThawed(request, events io.ReaderAt) bool {
	var buf [512]byte
	n, err := request.ReadAt(buf[:], 0)
	if err != io.EOF || string(buf[:n]) != "0\n" {
		return false
	}
	n, err = events.ReadAt(buf[:], 0)
	return err == io.EOF && strings.Contains("\n"+string(buf[:n]), "\nfrozen 0\n")
}

func pulseVMMFreezer(ctx context.Context, freeze, thaw io.Writer, thawed func() bool) (bool, error) {
	// Do not wait for frozen=1. Always undo even an ambiguous first write,
	// independently of cancellation. Only readback proves thaw.
	on, off := []byte("1"), []byte("0")
	if ctx.Err() != nil {
		return false, nil
	}
	_, _ = freeze.Write(on)
	n, err := thaw.Write(off)
	for retry := 0; !thawed(); retry++ {
		if retry == 3 {
			if err == nil && n != len(off) {
				err = io.ErrShortWrite
			}
			return true, errors.Join(errors.New("cannot confirm VMM cgroup thaw after memory.high wake"), err)
		}
		n, err = thaw.Write(off)
		time.Sleep(time.Millisecond)
	}
	return true, nil
}
