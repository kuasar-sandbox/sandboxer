package sandbox

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
)

func throttleStatLine(tid, name, state, flags string, start, threads int) string {
	fields := strings.Fields(strings.Repeat("0 ", 50))
	fields[0], fields[9-3] = state, flags
	fields[20-3], fields[22-3] = strconv.Itoa(threads), strconv.Itoa(start)
	return fmt.Sprintf("%s (%s) %s\n", tid, name, strings.Join(fields, " "))
}

func TestThrottleProbeThreadStat(t *testing.T) {
	for _, tc := range []struct {
		name, state, flags string
		ready, blocked     bool
	}{
		{"http ) server\n)", "S", "0", true, false},
		{"vcpu0", "R", "4194305", true, false},
		{"vcpu0", "R", "4194304", false, false},
		{"vcpu-test", "R", "1", false, false},
		{"vmm", "R", "1", false, false},
		{"vcpu1", "D", "1", false, true},
		{"vmm", "T", "0", false, false},
		{"vmm", "Z", "0", false, false},
	} {
		line := throttleStatLine("10", tc.name, tc.state, tc.flags, 45, 2)
		start, ready, blocked := throttleThreadStat(line, "10", 2)
		if start != 45 || ready != tc.ready || blocked != tc.blocked {
			t.Errorf("%+v: got start=%d ready=%v blocked=%v", tc, start, ready, blocked)
		}
	}
	for _, line := range []string{
		"", "10 (vcpu1) S", "10 (x (y",
		throttleStatLine("11", "vmm", "S", "0", 45, 2),
		throttleStatLine("10", "vmm", "S", "0", 45, 1),
		throttleStatLine("10", "vmm", "S", "?", 45, 2),
		throttleStatLine("10", "vmm", "S", "0", -1, 2),
	} {
		if start, _, _ := throttleThreadStat(line, "10", 2); start != 0 {
			t.Errorf("accepted malformed or stale stat %q", line)
		}
	}
}

func TestThrottleProbeRechecksAllThreads(t *testing.T) {
	dir := t.TempDir()
	write := func(path, data string) {
		t.Helper()
		if err := os.WriteFile(dir+"/"+path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tid := range []string{"20", "10"} {
		if err := os.Mkdir(dir+"/"+tid, 0700); err != nil {
			t.Fatal(err)
		}
	}
	write("10/stat", throttleStatLine("10", "vmm", "S", "0", 45, 2))
	write("20/stat", throttleStatLine("20", "vcpu0", "R", "1", 46, 2))
	first := readThrottleSample(dir)
	check := func(wantReady, wantThrottled bool) {
		t.Helper()
		ready, throttled := first.check(readThrottleSample(dir))
		if ready != wantReady || throttled != wantThrottled {
			t.Fatalf("ready=%v throttled=%v, want %v %v", ready, throttled, wantReady, wantThrottled)
		}
	}
	check(true, false)
	write("10/stat", throttleStatLine("10", "vmm", "D", "0", 45, 2))
	check(false, false) // missing wchan
	for _, name := range []string{"0", "io_schedule", "mem_cgroup_handle_over_high.extra"} {
		write("10/wchan", name)
		check(false, false)
	}
	write("10/wchan", "mem_cgroup_handle_over_high\n")
	check(false, true)
	write("20/stat", throttleStatLine("20", "vcpu0", "S", "0", 99, 2))
	check(false, false) // TID reused
	write("10/stat", throttleStatLine("10", "vmm", "S", "0", 45, 2))
	check(false, false)
	if err := os.RemoveAll(dir + "/20"); err != nil {
		t.Fatal(err)
	}
	write("10/stat", throttleStatLine("10", "vmm", "S", "0", 45, 1))
	check(false, false) // task set changed
}

func TestThrottleProbeRejectsStaleLeader(t *testing.T) {
	if ready, throttled := probeThrottle(os.Getpid(), ^uint64(0)); ready || throttled {
		t.Fatal("reused PID supplied evidence")
	}
}
