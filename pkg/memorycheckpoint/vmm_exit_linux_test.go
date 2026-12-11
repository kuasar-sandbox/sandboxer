//go:build linux

package memorycheckpoint

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestVMMIdentityRequiresExactPhysicalOwner(t *testing.T) {
	cmd := exec.Command("sleep", "30")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	cg := t.TempDir()
	if err := os.WriteFile(filepath.Join(cg, "cgroup.procs"), []byte(fmt.Sprintf("%d\n", cmd.Process.Pid)), 0600); err != nil {
		t.Fatal(err)
	}
	v, err := IdentifyVMM(cmd.Process.Pid, cg)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := v.CoversCgroup(cg); err != nil || !ok {
		t.Fatalf("exact cgroup: %v %v", ok, err)
	}
	if gone, err := v.Exited(); err != nil || gone {
		t.Fatalf("live process: %v %v", gone, err)
	}
	if err := os.WriteFile(filepath.Join(cg, "cgroup.procs"), []byte(fmt.Sprintf("%d\n%d\n", cmd.Process.Pid, os.Getpid())), 0600); err != nil {
		t.Fatal(err)
	}
	if ok, err := v.CoversCgroup(cg); err != nil || ok {
		t.Fatalf("foreign member hidden: %v %v", ok, err)
	}
	reused := v
	reused.StartTime++
	if gone, err := reused.Exited(); err != nil || !gone {
		t.Fatalf("PID reuse: %v %v", gone, err)
	}
	cmd.Process.Kill()
	cmd.Wait()
	if gone, err := v.Exited(); err != nil || !gone {
		t.Fatalf("exit: %v %v", gone, err)
	}
}
func TestVMMExitUnknownIsNotProof(t *testing.T) {
	if gone, err := (VMMIdentity{}).Exited(); gone || err == nil {
		t.Fatalf("empty proof %t %v", gone, err)
	}
	// A known PID and exact directory are necessary at preparation.
	d := t.TempDir()
	if err := os.WriteFile(filepath.Join(d, "cgroup.procs"), []byte(""), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := IdentifyVMM(os.Getpid(), d); err == nil {
		t.Fatal("unrelated cgroup accepted")
	}
	if _, err := IdentifyVMM(-1, d); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatal("invalid pid accepted")
	}
}
