package holder

import (
	"os"
	"os/exec"
	"testing"
)

func TestScanProgressAcrossExec(t *testing.T) {
	if os.Getenv("TEST_HOLDER_PROGRESS_CHILD") == "1" {
		advance, finish := InheritedScanReporter()
		if advance == nil {
			t.Fatal("no nonblocking progress fd")
		}
		advance(4096)
		advance(16384)
		finish()
		return
	}
	f, err := NewScanProgress()
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if got := DrainScanProgress(f); got != 0 {
		t.Fatalf("empty eventfd advanced by %d", got)
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestScanProgressAcrossExec$")
	cmd.Env = append(os.Environ(), "TEST_HOLDER_PROGRESS_CHILD=1", ScanProgressEnv+"=3")
	cmd.ExtraFiles = []*os.File{f}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child: %v %s", err, out)
	}
	if got := DrainScanProgress(f); got != 20480 {
		t.Fatalf("lost logical progress: got %d", got)
	}
	if got := DrainScanProgress(f); got != 0 {
		t.Fatalf("stale progress consumed twice: got %d", got)
	}
}

func TestScanProgressOptional(t *testing.T) {
	t.Setenv(ScanProgressEnv, "")
	if advance, finish := InheritedScanReporter(); advance != nil {
		t.Fatal("ordinary invocation enabled reporting")
	} else {
		finish()
	}
	if DrainScanProgress(nil) != 0 {
		t.Fatal("ordinary invocation advanced")
	}
}
