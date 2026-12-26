package sandbox

import (
	"os"
	"runtime"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
)

func TestSentryRuntimePreflight(t *testing.T) {
	valid := func() RuntimeSpec {
		s := RuntimeSpec{Disks: []RuntimeDiskSpec{{Overlay: true}}}
		s.Resources.Capacity.Memory = "512MiB"
		return s
	}
	if err := validateSentryRuntime(valid()); runtime.GOARCH != "amd64" {
		if err == nil || !strings.Contains(err.Error(), "linux/amd64") {
			t.Fatalf("unsupported arch: %v", err)
		}
		return
	} else if err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*RuntimeSpec){
		"writable root":    func(s *RuntimeSpec) { s.Disks[0].Overlay = false },
		"additional disk":  func(s *RuntimeSpec) { s.Disks = append(s.Disks, RuntimeDiskSpec{}) },
		"slot":             func(s *RuntimeSpec) { s.Disks[0].Slot = true },
		"tap":              func(s *RuntimeSpec) { s.Network.TAP = "tap0" },
		"controller":       func(s *RuntimeSpec) { s.Resources.Control.Controller = "/controller" },
		"live":             func(s *RuntimeSpec) { s.LiveRefs = []string{"live://source"} },
		"kernel arguments": func(s *RuntimeSpec) { s.Cmdline = "quiet" },
		"partial startup":  func(s *RuntimeSpec) { s.Resources.Startup = &config.StartupConfig{Memory: "256MiB"} },
	} {
		s := valid()
		change(&s)
		if err := validateSentryRuntime(s); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestSentryRequiresProjectBuild(t *testing.T) {
	if runtime.GOARCH != "amd64" {
		t.Skip("Linux amd64 only")
	}
	bin := t.TempDir() + "/runsc"
	t.Setenv("SANDBOX_GVISOR_PATH", bin)
	for _, build := range []string{"upstream", "kuasar-v1-abc", "kuasar-v1-" + strings.Repeat("z", 64), "kuasar-v1-" + strings.Repeat("1", 64)} {
		if err := os.WriteFile(bin, []byte("#!/bin/sh\necho 'runsc version "+build+"'\n"), 0700); err != nil {
			t.Fatal(err)
		}
		path, hash, err := ProbeSentry(t.Context())
		if strings.HasSuffix(build, strings.Repeat("1", 64)) {
			if err != nil || path != bin || hash != strings.Repeat("1", 64) {
				t.Fatalf("valid build %s %s %v", path, hash, err)
			}
		} else if err == nil {
			t.Errorf("accepted %q", build)
		}
	}
}
