package resource

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Enable explicitly on a disposable systemd host; ordinary unit tests do not
// create host services. Both children use real process/cgroup identities.
func TestHolderSeparationSystemd(t *testing.T) {
	if os.Getenv("KUASAR_HOLDER_SYSTEMD_TEST") != "1" {
		t.Skip("requires explicit root systemd integration host")
	}
	if os.Geteuid() != 0 {
		t.Fatal("systemd integration requires root")
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"managed", "unmanaged"} {
		t.Run(mode, func(t *testing.T) {
			cid, err := NewClientID()
			if err != nil {
				t.Fatal(err)
			}
			directory := t.TempDir()
			unit := "kuasar-holder-test-" + cid + ".service"
			cleanup := func() { exec.Command("systemctl", "stop", unit, "kuasar-holder-"+cid+".scope").Run() }
			defer cleanup()
			command := exec.Command("systemd-run", "--quiet", "--unit="+unit, "--property=Type=exec", "--property=Delegate=yes", "--property=KillMode=control-group", "--property=TimeoutStopSec=5s",
				"--setenv=KUASAR_HOLDER_SCOPE_ROLE=runtime", "--setenv=KUASAR_HOLDER_SCOPE_CID="+cid, "--setenv=KUASAR_HOLDER_SCOPE_DIRECTORY="+directory, "--setenv=KUASAR_HOLDER_SCOPE_MODE="+mode,
				binary, "-test.run=^TestHolderSeparationChild$", "-test.timeout=40s")
			if out, err := command.CombinedOutput(); err != nil {
				t.Fatalf("start runtime: %v %s", err, out)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var identity ProcessIdentity
			ready := filepath.Join(directory, "ready")
			for {
				body, err := os.ReadFile(ready)
				if err == nil {
					if err = json.Unmarshal(body, &identity); err != nil {
						t.Fatal(err)
					}
					break
				}
				select {
				case <-ctx.Done():
					out, _ := exec.Command("journalctl", "--no-pager", "-u", unit, "-n", "40").CombinedOutput()
					t.Fatalf("holder never separated: %v\n%s", ctx.Err(), out)
				case <-time.After(20 * time.Millisecond):
				}
			}
			if got, err := ProcessCgroup(identity.PID); err != nil || got != HolderScopePath(cid) {
				t.Fatal("holder path", got, err)
			}
			if out, err := exec.Command("systemctl", "stop", unit).CombinedOutput(); err != nil {
				t.Fatalf("stop runtime: %v %s", err, out)
			}
			if alive, err := identity.Alive(); err != nil || !alive {
				t.Fatal("old runtime unit killed independent holder", alive, err)
			}
			if err = os.WriteFile(filepath.Join(directory, "finish"), nil, 0600); err != nil {
				t.Fatal(err)
			}
			for {
				alive, err := identity.Alive()
				if err != nil {
					t.Fatal(err)
				}
				if !alive {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("holder failed to exit after content end")
				case <-time.After(20 * time.Millisecond):
				}
			}
		})
	}
}

func TestHolderSeparationChild(t *testing.T) {
	role := os.Getenv("KUASAR_HOLDER_SCOPE_ROLE")
	if role == "" {
		t.Skip("integration child only")
	}
	directory, cid := os.Getenv("KUASAR_HOLDER_SCOPE_DIRECTORY"), os.Getenv("KUASAR_HOLDER_SCOPE_CID")
	if role == "runtime" {
		path, err := ProcessCgroup(os.Getpid())
		if err != nil {
			t.Fatal(err)
		}
		ctl := filepath.Join(path, "ctl")
		if err = os.Mkdir(ctl, 0755); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(ctl, "cgroup.procs"), []byte(fmt.Sprint(os.Getpid())), 0600); err != nil {
			t.Fatal(err)
		}
		binary, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		command := exec.Command(binary, "-test.run=^TestHolderSeparationChild$", "-test.timeout=35s")
		command.Env = append(os.Environ(), "KUASAR_HOLDER_SCOPE_ROLE=holder")
		command.Stdout = os.Stdout
		command.Stderr = os.Stderr
		if err = command.Start(); err != nil {
			t.Fatal(err)
		}
		if err = command.Wait(); err != nil {
			t.Fatal(err)
		}
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	identity, err := IdentifyProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	if os.Getenv("KUASAR_HOLDER_SCOPE_MODE") == "managed" {
		source, _ := NewClientID()
		err = DetachHolder(ctx, ClientAccount{ClientID: cid, SandboxID: "scope-test", Pool: "default", Role: RoleHolder, Phase: PhaseActive, Memory: 512 << 20, Revision: 2, Process: identity, SplitSource: source, SplitRevision: 1})
	} else {
		err = DetachUnmanagedHolder(ctx, cid)
	}
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(identity)
	if err = os.WriteFile(filepath.Join(directory, "ready"), body, 0600); err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(directory, "finish")); err == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}
