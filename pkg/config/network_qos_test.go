package config

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func networkPPS(n uint64) *uint64 { return &n }

func TestNetworkQoSDefaultsAndLimits(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy NetworkQoSConfig
		want   NetworkQoSLimits
	}{
		{"omitted", NetworkQoSConfig{}, NetworkQoSLimits{}},
		{"zero", NetworkQoSConfig{Bandwidth: "0", PPS: networkPPS(0)}, NetworkQoSLimits{}},
		{"bandwidth", NetworkQoSConfig{Bandwidth: "100MiB"}, NetworkQoSLimits{Bandwidth: 104857600}},
		{"pps", NetworkQoSConfig{PPS: networkPPS(100000)}, NetworkQoSLimits{PPS: 100000}},
		{"both", NetworkQoSConfig{Bandwidth: "1.5KiB", PPS: networkPPS(2000)}, NetworkQoSLimits{Bandwidth: 1536, PPS: 2000}},
		{"exact uint64", NetworkQoSConfig{Bandwidth: "18446744073709551615", PPS: networkPPS(math.MaxUint64)}, NetworkQoSLimits{Bandwidth: math.MaxUint64, PPS: math.MaxUint64}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.policy.Limits()
			if err != nil || got != tc.want {
				t.Fatalf("limits=%+v err=%v, want %+v", got, err, tc.want)
			}
		})
	}
	// Existing configurations have no new requirement or changed default.
	old, _, err := LoadConfigBytesWithPresence([]byte("resources: {capacity: {cpu: 1, memory: 1GiB}}"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := old.Resources.Network.Limits()
	if err != nil || got != (NetworkQoSLimits{}) || old.Resources.Network.PPS != nil {
		t.Fatalf("old config acquired limits: %+v, %v", got, err)
	}
}

func TestNetworkQoSInvalidLeaves(t *testing.T) {
	for _, leaf := range []string{
		"bandwidth: ''", "bandwidth: null", "bandwidth: -1", "bandwidth: 0.1B",
		"bandwidth: 100MiB/s", "bandwidth: 1Mbps", "bandwidth: 18446744073709551616",
		"bandwidth: []", "bandwidth: true",
		"pps: -1", "pps: 1.0", "pps: 1.5", "pps: '1'", "pps: null",
		"pps: true", "pps: []", "pps: {}", "pps: 18446744073709551616",
		"pps: 0, pps: 1", "bandwith: 1MiB",
	} {
		t.Run(leaf, func(t *testing.T) {
			_, _, err := LoadConfigBytesWithPresence([]byte("resources: {network: {" + leaf + "}}"))
			if err == nil {
				t.Fatal("invalid network policy accepted")
			}
		})
	}
	for _, raw := range []string{
		"resources: {network: []}", "resources: {network: 10}",
	} {
		if _, _, err := LoadConfigBytesWithPresence([]byte(raw)); err == nil {
			t.Fatalf("non-mapping accepted: %s", raw)
		}
	}
	for _, raw := range []string{
		"bandwidth: 0", "bandwidth: '0'", "bandwidth: 1B", "bandwidth: 1.0KiB",
		"pps: 0", "pps: 18446744073709551615",
	} {
		if _, _, err := LoadConfigBytesWithPresence([]byte("resources: {network: {" + raw + "}}")); err != nil {
			t.Fatalf("valid %s: %v", raw, err)
		}
	}
}

func TestNetworkQoSScalarAliases(t *testing.T) {
	raw := []byte("resources:\n  capacity: {cpu: &pps 1000, memory: &rate 1MiB}\n  network: {bandwidth: *rate, pps: *pps}\n")
	var ordinary struct {
		Resources struct {
			Network struct {
				Bandwidth string
				PPS       uint64
			}
		}
	}
	if err := yaml.Unmarshal(raw, &ordinary); err != nil {
		t.Fatal(err)
	}
	cfg, _, err := LoadConfigBytesWithPresence(raw)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Resources.Network.Bandwidth != ordinary.Resources.Network.Bandwidth || cfg.Resources.Network.PPS == nil || *cfg.Resources.Network.PPS != ordinary.Resources.Network.PPS {
		t.Fatalf("scalar aliases differ from normal YAML decoding: %+v", cfg.Resources.Network)
	}
	for _, raw := range []string{
		"resources: {capacity: {memory: &invalid -1}, network: {bandwidth: *invalid}}",
		"resources: {capacity: {cpu: &invalid 1.5}, network: {pps: *invalid}}",
		"resources: {capacity: &invalid {}, network: {pps: *invalid}}",
	} {
		if _, _, err := LoadConfigBytesWithPresence([]byte(raw)); err == nil {
			t.Fatalf("alias bypassed leaf validation: %s", raw)
		}
	}
}

func TestNetworkQoSOverlayAndRoundtrip(t *testing.T) {
	dir := t.TempDir()
	base, overlay := filepath.Join(dir, "base.yaml"), filepath.Join(dir, "overlay.yaml")
	if err := os.WriteFile(base, []byte("resources: {network: {bandwidth: 100MiB, pps: 100000}}"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(overlay, []byte("resources: {network: {pps: 0}}"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, presence, err := LoadMergedWithPresence([]string{base, overlay})
	if err != nil {
		t.Fatal(err)
	}
	c := cfg.Resources.Network
	if c.Bandwidth != "100MiB" || c.PPS == nil || *c.PPS != 0 || !presence.Has("resources.network.pps") {
		t.Fatalf("omitted/zero overlay lost: %+v", c)
	}
	if err := os.WriteFile(overlay, []byte("resources: {network: {bandwidth: 0}}"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, _, err = LoadMergedWithPresence([]string{base, overlay})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Resources.Network.Bandwidth != "0" || cfg.Resources.Network.PPS == nil || *cfg.Resources.Network.PPS != 100000 {
		t.Fatalf("bandwidth clear did not preserve omitted pps: %+v", cfg.Resources.Network)
	}
	for _, original := range []NetworkQoSConfig{{}, c, {Bandwidth: "0", PPS: networkPPS(math.MaxUint64)}} {
		for _, format := range []string{"yaml", "json"} {
			var data []byte
			var decoded NetworkQoSConfig
			if format == "yaml" {
				data, err = yaml.Marshal(original)
				if err == nil {
					err = yaml.Unmarshal(data, &decoded)
				}
			} else {
				data, err = json.Marshal(original)
				if err == nil {
					err = json.Unmarshal(data, &decoded)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(decoded, original) {
				t.Fatalf("%s roundtrip: %s => %+v, want %+v", format, data, decoded, original)
			}
		}
	}
}

func TestNetworkQoSRuntimeValidationWithoutNIC(t *testing.T) {
	cfg := &SandboxConfig{Resources: ResourcesConfig{
		Capacity:    CapacityConfig{CPU: 1, Memory: "1GiB"},
		Allocatable: AllocatableConfig{CPU: 1, Memory: "1GiB"},
		Network:     NetworkQoSConfig{Bandwidth: "1MiB", PPS: networkPPS(1000)},
	}}
	if err := (HostPolicy{}).validateRuntimeResources(cfg, false); err != nil {
		t.Fatalf("network QoS should not require a NIC or cgroup: %v", err)
	}
	cfg.Resources.Network.Bandwidth = "invalid"
	for _, validate := range []func() error{func() error { return (HostPolicy{}).validateRuntimeResources(cfg, false) }, cfg.ValidateRestoreHostConfig} {
		if err := validate(); err == nil || !strings.Contains(err.Error(), "resources.network.bandwidth") {
			t.Fatalf("invalid host policy was not rejected without a NIC: %v", err)
		}
	}
}

func TestNetworkQoSHostPolicyAndPortableBoundary(t *testing.T) {
	for _, mode := range []string{"from", "restore"} {
		t.Run(mode, func(t *testing.T) {
			host := restoreHostConfig()
			host.Resources.Network = NetworkQoSConfig{Bandwidth: "100MiB", PPS: networkPPS(100000)}
			artifact := validPortableConfig()
			if mode == "from" {
				artifact = portableFromFixture()
				host.Network.TAP = "tap0"
				host.Boot.Root = RootConfig{Overlay: &OverlayConfig{DiffTemplate: "file:///node/root.ext4"}}
			}
			before, err := MarshalPortableSandboxConfig(artifact)
			if err != nil {
				t.Fatal(err)
			}
			var runtime *SandboxConfig
			var c0 *PortableSandboxConfig
			if mode == "from" {
				runtime, c0, err = ApplyFromRules(artifact, host, FieldPresence{}, ApplyFromOptions{})
			} else {
				runtime, c0, err = ApplyRestoreRules(artifact, host, FieldPresence{})
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(runtime.Resources.Network, host.Resources.Network) {
				t.Fatalf("current host network policy lost: %+v", runtime.Resources.Network)
			}
			*runtime.Resources.Network.PPS = 0
			if *host.Resources.Network.PPS != 100000 {
				t.Fatal("host PPS pointer aliased")
			}
			portable, err := MarshalPortableSandboxConfig(c0)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(portable, []byte("bandwidth")) || bytes.Contains(portable, []byte("pps")) {
				t.Fatalf("host network policy leaked into portable: %s", portable)
			}
			after, err := MarshalPortableSandboxConfig(artifact)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, after) {
				t.Fatal("source portable artifact mutated")
			}
		})
	}
}

func TestNetworkQoSFromReplaceBoot(t *testing.T) {
	artifact := portableFromFixture()
	artifact.Resources.Allocatable.CPU = float64(artifact.Resources.Capacity.CPU)
	host := restoreHostConfig()
	host.Resources.Control = ControlConfig{}
	host.Resources.Network = NetworkQoSConfig{Bandwidth: "1MiB", PPS: networkPPS(1000)}
	host.Network.TAP = "tap0"
	host.Boot.Root = RootConfig{Base: "file:///node/replacement.image", Overlay: &OverlayConfig{DiffTemplate: "file:///node/root.ext4"}}
	runtime, c0, err := ApplyFromRules(artifact, host, FieldPresence{}, ApplyFromOptions{ReplaceBoot: true})
	if err != nil {
		t.Fatal(err)
	}
	if c0 != nil {
		t.Fatal("replace-boot retained a source baseline")
	}
	if !reflect.DeepEqual(runtime.Resources.Network, host.Resources.Network) {
		t.Fatalf("replace-boot lost current network policy: %+v", runtime.Resources.Network)
	}
	*runtime.Resources.Network.PPS = 0
	if *host.Resources.Network.PPS != 1000 {
		t.Fatal("replace-boot shared host PPS")
	}
}
