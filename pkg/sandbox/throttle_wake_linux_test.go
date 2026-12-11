package sandbox

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeWakeFile(t *testing.T, path, value string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(value+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestThrottleWakeRunnerOwnership(t *testing.T) {
	proc := t.TempDir()
	const unit = "/sandbox.slice/sandbox-runner.slice/example@run-123.service"
	for _, candidate := range []string{unit, strings.Replace(unit, "runner", "builder", 1), "/user.slice/example@run.service", unit + "/nested", strings.Replace(unit, "run-123", "", 1)} {
		writeWakeFile(t, proc+"/self/cgroup", "0::"+candidate+"/ctl")
		writeWakeFile(t, proc+"/11/cgroup", "0::"+candidate+"/ctl")
		writeWakeFile(t, proc+"/12/cgroup", "0::"+candidate+"/vmm")
		if got := runnerOwnsVMM(proc, candidate+"/vmm", 11, 12); got != (candidate == unit) {
			t.Errorf("ownership for %q = %t", candidate, got)
		}
		writeWakeFile(t, proc+"/11/cgroup", "0::"+candidate+"/vmm")
		if runnerOwnsVMM(proc, candidate+"/vmm", 11, 12) {
			t.Fatal("accepted parent inside VMM group")
		}
	}
	group, err := os.Open(proc)
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	if attempted, err := wakeThrottledVMM(t.Context(), group, 12, 1); attempted || err != nil {
		t.Fatalf("ordinary directory attempted=%t err=%v", attempted, err)
	}
}

func TestThrottleWakeLeaf(t *testing.T) {
	proc, leaf := t.TempDir(), t.TempDir()
	writeWakeFile(t, leaf+"/cgroup.type", "domain")
	writeWakeFile(t, leaf+"/cgroup.stat", "nr_descendants 0\nnr_dying_descendants 0")
	const kvm = "Name:\tkvm-nx-lpage-recovery-15\nPid:\t17\nKthread:\t1"
	for _, tc := range []struct {
		procs, status string
		want          bool
	}{
		{"12", "", true},
		{"17\n12", kvm, true},
		{"17", kvm, false},
		{"12\n0", "", false},
		{"12\n?", "", false},
		{"12\n18", "", false},
		{"12\n17", "Name:\tkvm-worker\nKthread:\t0", false},
		{"12\n17", "Name:\tother\nKthread:\t1", false},
	} {
		writeWakeFile(t, leaf+"/cgroup.procs", tc.procs)
		writeWakeFile(t, proc+"/17/status", tc.status)
		if got := exclusiveVMMLeaf(proc, leaf, 12); got != tc.want {
			t.Errorf("procs=%q status=%q exclusive=%t", tc.procs, tc.status, got)
		}
	}
	writeWakeFile(t, leaf+"/cgroup.procs", "12")
	writeWakeFile(t, leaf+"/cgroup.stat", "nr_descendants 1")
	if exclusiveVMMLeaf(proc, leaf, 12) {
		t.Fatal("accepted child group")
	}
}

func TestThrottleWakeHierarchy(t *testing.T) {
	root := t.TempDir()
	parent := root + "/unit"
	leaf := parent + "/vmm"
	for _, dir := range []string{parent, leaf} {
		writeWakeFile(t, dir+"/memory.high", "max")
		writeWakeFile(t, dir+"/cgroup.freeze", "0")
		writeWakeFile(t, dir+"/cgroup.events", "populated 1\nfrozen 0")
	}
	if !throttleWakeAllowed(root, leaf) {
		t.Fatal("expected eligible group without swap controller")
	}
	for _, dir := range []string{parent, leaf} {
		for _, file := range []string{"memory.high", "memory.swap.high", "cgroup.freeze", "cgroup.events"} {
			writeWakeFile(t, dir+"/"+file, "1")
			if throttleWakeAllowed(root, leaf) {
				t.Fatalf("accepted restriction %s/%s", dir, file)
			}
			clear := map[string]string{"memory.high": "max", "memory.swap.high": "max", "cgroup.freeze": "0", "cgroup.events": "frozen 0"}
			writeWakeFile(t, dir+"/"+file, clear[file])
			if !throttleWakeAllowed(root, leaf) {
				t.Fatalf("rejected clear hierarchy after %s/%s", dir, file)
			}
		}
	}
	writeWakeFile(t, root+"/cgroup.freeze", "0")
	if throttleWakeAllowed(root, leaf) {
		t.Fatal("accepted hidden ancestors")
	}
}

type wakeWrite func([]byte) (int, error)

func (w wakeWrite) Write(p []byte) (int, error) { return w(p) }

func TestThrottleWakePulse(t *testing.T) {
	for _, tc := range []struct {
		name, writes string
		failures     int
		wantErr      bool
	}{
		{"cancel-before", "", 0, false},
		{"cancel-after", "10", 0, false},
		{"ambiguous-freeze", "10", 0, false},
		{"retry-thaw", "1000", 2, false},
		{"thaw-failed", "10000", 4, true},
		{"readback-failed", "10000", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.name == "cancel-before" {
				cancel()
			}
			var writes string
			freeze := wakeWrite(func(b []byte) (int, error) {
				writes += string(b)
				cancel()
				if tc.name == "ambiguous-freeze" {
					return 0, io.ErrShortWrite
				}
				return len(b), nil
			})
			thaw := wakeWrite(func(b []byte) (int, error) {
				writes += string(b)
				if len(writes)-1 <= tc.failures {
					return 0, nil
				}
				return len(b), nil
			})
			attempted, err := pulseVMMFreezer(ctx, freeze, thaw, func() bool {
				if !strings.HasPrefix(writes, "10") {
					t.Fatalf("readback before thaw: %q", writes)
				}
				return len(writes)-1 > tc.failures && tc.name != "readback-failed"
			})
			if attempted != (tc.writes != "") || writes != tc.writes || (err != nil) != tc.wantErr {
				t.Fatalf("attempted=%t writes=%q err=%v", attempted, writes, err)
			}
			if tc.name == "thaw-failed" && !errors.Is(err, io.ErrShortWrite) {
				t.Fatalf("lost write failure: %v", err)
			}
		})
	}
}

func TestThrottleWakeThawEvidence(t *testing.T) {
	for _, tc := range []struct {
		request, events string
		want            bool
	}{
		{"0\n", "populated 1\nfrozen 0\n", true},
		{"1\n", "frozen 0\n", false},
		{"0\n", "frozen 1\n", false},
		{"0\n", "not_frozen 0\n", false},
		{"0\n", "", false},
	} {
		if got := vmmThawed(strings.NewReader(tc.request), strings.NewReader(tc.events)); got != tc.want {
			t.Errorf("request=%q events=%q thawed=%t", tc.request, tc.events, got)
		}
	}
}
