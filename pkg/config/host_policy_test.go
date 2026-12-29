package config

import (
	"strings"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/internal/executor"
)

func TestGVisorHostPolicy(t *testing.T) {
	policy := ForExecutor(executor.GVisor)
	for name, configure := range map[string]func(*SandboxConfig){
		"overhead":       func(c *SandboxConfig) { c.Resources.Overhead = &OverheadConfig{Memory: "48MiB"} },
		"watermark_high": func(c *SandboxConfig) { c.Resources.WatermarkHigh = &WatermarkHighConfig{Ratio: 0.75} },
		"fractional_cpu": func(c *SandboxConfig) { c.Resources.Allocatable.CPU = 0.5 },
		"hostname":       func(c *SandboxConfig) { c.Network.Hostname = "loopback-only" },
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := Load(writeYAML(t, minimalCold))
			if err != nil {
				t.Fatal(err)
			}
			cfg.Network = NetworkConfig{}
			configure(cfg)
			if err := policy.ValidateCold(cfg); err != nil {
				t.Fatal(err)
			}
			if err := policy.ValidateRuntime(cfg); err != nil {
				t.Fatal(err)
			}
			if cfg.Resources.Control.CgroupPath != "" || cfg.Network.hasSource() {
				t.Fatal("validation changed host bindings")
			}
			if cfg.ValidateCold() == nil || ForExecutor(executor.KVM).ValidateRuntime(cfg) == nil {
				t.Fatal("accepted a gVisor-only policy for KVM")
			}
		})
	}
}

func TestGVisorHostPolicyRejectsInvalidInputs(t *testing.T) {
	policy := ForExecutor(executor.GVisor)
	for name, configure := range map[string]func(*SandboxConfig){
		"overhead":       func(c *SandboxConfig) { c.Resources.Overhead = &OverheadConfig{Memory: "invalid"} },
		"watermark_high": func(c *SandboxConfig) { c.Resources.WatermarkHigh = &WatermarkHighConfig{Ratio: 1} },
		"cpu":            func(c *SandboxConfig) { c.Resources.Allocatable.CPU = 3 },
		"dynamic":        func(c *SandboxConfig) { c.Resources.Control.Controller = "/tmp/controller.sock" },
		"controller_with_path": func(c *SandboxConfig) {
			c.Resources.Control = ControlConfig{Controller: "/tmp/controller.sock", CgroupPath: t.TempDir()}
		},
		"fd_without_path": func(c *SandboxConfig) { c.Resources.Control.CgroupFD = 3 },
		"invalid_path":    func(c *SandboxConfig) { c.Resources.Control.CgroupPath = t.TempDir() + "/missing" },
		"long_hostname":   func(c *SandboxConfig) { c.Network.Hostname = strings.Repeat("界", 22) },
		"nul":             func(c *SandboxConfig) { c.Network.Hostname = "a\x00b" },
		"ip_without_tap":  func(c *SandboxConfig) { c.Network.IP = "192.0.2.2/24" },
		"mtu_without_tap": func(c *SandboxConfig) { c.Network.MTU = 1400 },
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := Load(writeYAML(t, minimalCold))
			if err != nil {
				t.Fatal(err)
			}
			cfg.Network = NetworkConfig{Hostname: "loopback-only"}
			configure(cfg)
			if policy.ValidateCold(cfg) == nil || policy.ValidateRuntime(cfg) == nil {
				t.Fatal("invalid host input accepted")
			}
		})
	}
}

func TestGVisorHostPolicyFromAndRestore(t *testing.T) {
	policy := ForExecutor(executor.GVisor)
	artifact := validPortableConfig()
	host := restoreHostConfig()
	host.Resources.Control = ControlConfig{}
	host.Resources.Overhead = &OverheadConfig{Memory: "48MiB"}
	host.Resources.WatermarkHigh = &WatermarkHighConfig{Ratio: 0.75}
	host.Network.Hostname = "loopback-only"
	presence := restorePresence("network.hostname", "resources.overhead.memory", "resources.watermark_high.ratio")
	for _, request := range []string{executor.GVisor, executor.Auto} {
		if err := ValidateRestoreRequest(host, presence, request, true); err != nil {
			t.Fatalf("request %s: %v", request, err)
		}
	}
	if ValidateRestoreRequest(host, presence, executor.Auto, false) == nil || ForExecutor(executor.KVM).ValidateRestoreHostConfigWithPresence(host, presence) == nil {
		t.Fatal("KVM must require explicit cgroup and link bindings")
	}
	for _, tc := range []struct {
		cpu      float64
		override bool
	}{{1.5, false}, {0.5, true}} {
		if tc.override {
			host.Resources.Allocatable.CPU = tc.cpu
			presence.add("resources.allocatable.cpu")
		}
		cfg, c0, err := policy.ApplyRestoreRules(artifact, host, presence)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Resources.Allocatable.CPU != tc.cpu || cfg.Resources.Control.CgroupPath != "" ||
			cfg.Resources.Overhead.Memory != "48MiB" || cfg.Resources.WatermarkHigh.Ratio != 0.75 ||
			cfg.Network != host.Network || c0.Network.Enabled || c0.Resources.Allocatable.CPU != 1.5 {
			t.Fatalf("unexpected bindings: resources=%+v network=%+v C0=%+v", cfg.Resources, cfg.Network, c0)
		}
		if _, _, err := ApplyRestoreRules(artifact, host, presence); err == nil || !strings.Contains(err.Error(), "cgroup_path") {
			t.Fatalf("KVM accepted fractional cpu without cgroup_path: %v", err)
		}
	}
	cold, err := Load(writeYAML(t, minimalCold))
	if err != nil {
		t.Fatal(err)
	}
	host.Boot = cold.Boot
	cfg, _, err := policy.ApplyFromRules(artifact, host, presence, ApplyFromOptions{ReplaceBoot: true})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Resources.Allocatable.CPU != 0.5 || cfg.Network != host.Network {
		t.Fatalf("bad E bindings: %+v", cfg)
	}
}

func TestAutoRestoreDefersExecutorSpecificRules(t *testing.T) {
	host := restoreHostConfig()
	host.Resources.Control.Controller = "/tmp/controller.sock"
	if err := ValidateRestoreRequest(host, FieldPresence{}, executor.Auto, true); err != nil {
		t.Fatalf("valid KVM policy failed preflight: %v", err)
	}
	if err := ForExecutor(executor.GVisor).ValidateRestoreHostConfigWithPresence(host, FieldPresence{}); err == nil {
		t.Fatal("accepted dynamic control on a gVisor snapshot")
	}
}

func TestGVisorHostDiscardPolicy(t *testing.T) {
	c, err := Load(writeYAML(t, minimalCold))
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"", "auto", "manual"} {
		c.Resources.DiffCOW.Discard = mode
		for _, selected := range []string{executor.GVisor, executor.KVM} {
			policy := ForExecutor(selected)
			for _, validate := range []func(*SandboxConfig) error{policy.ValidateCold, policy.ValidateRuntime} {
				err := validate(c)
				if selected == executor.GVisor && mode == "manual" {
					if err == nil || !strings.Contains(err.Error(), "discard=manual") {
						t.Fatalf("manual: %v", err)
					}
				} else if err != nil {
					t.Fatalf("%s %q: %v", selected, mode, err)
				}
				if c.Resources.DiffCOW.Discard != mode {
					t.Fatal("validation changed discard presence")
				}
			}
		}
	}
}
