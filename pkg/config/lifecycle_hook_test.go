package config

import (
	"strings"
	"testing"
)

func TestLifecycleHookColdInheritanceAndPortableRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name, yaml   string
		main, plugin bool
	}{
		{"inherit both", "", true, true},
		{"clear main", "launch: {lifecycle_hook: false}", false, true},
		{"replace plugin", "launch: {plugin: [{exec: /new}]}", true, false},
		{"clear both", "launch: {lifecycle_hook: false, plugin: [{exec: /new, lifecycle_hook: false}]}", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := portableFromFixture()
			source.Launch.LifecycleHook = true
			source.Launch.Plugin = []PortablePluginConfig{{Exec: "/plugin", LifecycleHook: true}}
			host, presence, err := LoadConfigBytesWithPresence([]byte("network: {tap: tap0}\nboot:\n  kernel: file:///node/vmlinux\n  runtime: file:///node/runtime\n  root:\n    overlay: {diff_template: file:///upper.ext4}\n" + tc.yaml))
			if err != nil {
				t.Fatal(err)
			}
			runtime, portable, err := ApplyFromRules(source, host, presence, ApplyFromOptions{})
			if err != nil {
				t.Fatal(err)
			}
			raw, err := MarshalPortableSandboxConfig(portable)
			if err != nil {
				t.Fatal(err)
			}
			saved, err := ParsePortableSandboxConfig(raw)
			if err != nil {
				t.Fatal(err)
			}
			for _, launch := range []PortableLaunchConfig{saved.Launch, portableLaunch(runtime.Launch)} {
				if launch.LifecycleHook != tc.main || len(launch.Plugin) != 1 || launch.Plugin[0].LifecycleHook != tc.plugin {
					t.Fatalf("unexpected hook policy: %+v", launch)
				}
			}
			if !tc.main && !tc.plugin && strings.Contains(string(raw), "lifecycle_hook") {
				t.Fatal("disabled policy should be omitted from portable YAML")
			}
			if !source.Launch.LifecycleHook || !source.Launch.Plugin[0].LifecycleHook {
				t.Fatal("mutated source hook policy")
			}
		})
	}
}

func TestLifecycleHookMemoryRestoreBoundary(t *testing.T) {
	for _, yaml := range []string{
		"launch: {lifecycle_hook: true}", "launch: {lifecycle_hook: false}",
		"launch: {plugin: [{exec: /plugin, lifecycle_hook: true}]}",
	} {
		host, presence, err := LoadConfigBytesWithPresence([]byte(yaml))
		if err != nil {
			t.Fatal(err)
		}
		if err := rejectRestoreColdOnly(host, presence); err == nil {
			t.Fatalf("memory restore accepted %s", yaml)
		}
	}
	if err := rejectRestoreColdOnly(&SandboxConfig{Launch: LaunchConfig{LifecycleHook: true}}, FieldPresence{}); err == nil {
		t.Fatal("memory restore accepted a direct API override")
	}
}
