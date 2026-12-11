package sandbox

import (
	"maps"
	"os"
	"strconv"
	"strings"
)

// Bound each attempt even if the VMM is creating threads during the scan.
const maxThrottleThreads = 512

// probeThrottle takes two complete samples of the same CH. Never accumulate
// "ready" bits across retries: a thread can enter D after an earlier sample.
// Neither the process-wide guest time nor one busy vCPU speaks for its peers.
func probeThrottle(pid int, startTime uint64) (ready, throttled bool) {
	if pid <= 0 || startTime == 0 {
		return false, false
	}
	leader := strconv.Itoa(pid)
	task := "/proc/" + leader + "/task"
	first := readThrottleSample(task)
	if first.starts[leader] != startTime {
		return false, false
	}
	return first.check(readThrottleSample(task))
}

type throttleSample struct {
	starts    map[string]uint64 // TID -> stat starttime
	ready     bool
	throttled bool
}

func (s throttleSample) check(last throttleSample) (ready, throttled bool) {
	if len(s.starts) == 0 || !maps.Equal(s.starts, last.starts) {
		return false, false
	}
	return last.ready, last.throttled
}

func readThrottleSample(task string) throttleSample {
	dir, err := os.Open(task)
	if err != nil {
		return throttleSample{}
	}
	defer dir.Close()
	names, err := dir.Readdirnames(maxThrottleThreads + 1)
	if err != nil || len(names) == 0 || len(names) > maxThrottleThreads {
		return throttleSample{}
	}
	s := throttleSample{starts: make(map[string]uint64, len(names)), ready: true}
	for _, tid := range names {
		path := task + "/" + tid
		raw, err := os.ReadFile(path + "/stat")
		if err != nil {
			return throttleSample{}
		}
		start, ready, blocked := throttleThreadStat(string(raw), tid, len(names))
		if start == 0 || s.starts[tid] != 0 {
			return throttleSample{}
		}
		s.starts[tid] = start
		s.ready = s.ready && ready
		if blocked && !s.throttled {
			wchan, err := os.ReadFile(path + "/wchan")
			s.throttled = err == nil && strings.TrimSpace(string(wchan)) == "mem_cgroup_handle_over_high"
		}
	}
	return s
}

func throttleThreadStat(stat, tid string, threads int) (start uint64, ready, blocked bool) {
	// The comm field can itself contain spaces, newlines and parentheses.
	body, ok := strings.CutPrefix(stat, tid+" (")
	end := strings.LastIndex(body, ") ")
	if !ok || end < 0 {
		return 0, false, false
	}
	f := strings.Fields(body[end+2:]) // starts at field 3 (state)
	if len(f) < 50 || len(f[0]) != 1 || f[20-3] != strconv.Itoa(threads) {
		return 0, false, false
	}
	start, err := strconv.ParseUint(f[22-3], 10, 64)
	flags, flagErr := strconv.ParseUint(f[9-3], 10, 64)
	if err != nil || flagErr != nil {
		return 0, false, false
	}
	// The high penalty uses TASK_KILLABLE (D). S is an interruptible
	// sleep. R alone could still be on the way into the penalty. On KVM,
	// PF_VCPU marks the guest accounting interval (linux/vtime.h).
	const pfVCPU = 0x00000001
	if f[0] == "R" && flags&pfVCPU != 0 {
		id, isVCPU := strings.CutPrefix(body[:end], "vcpu")
		_, err := strconv.ParseUint(id, 10, 32)
		return start, isVCPU && err == nil, false
	}
	return start, f[0] == "S", f[0] == "D"
}
