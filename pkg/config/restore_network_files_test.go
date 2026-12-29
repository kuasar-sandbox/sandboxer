package config

import (
	"bytes"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestManagedNetworkFilesOnlyMarkEphemeralProjection(t *testing.T) {
	cfg := &SandboxConfig{Files: []FileConfig{
		{Path: "/etc/hosts", Content: "tenant"},
		{Path: "/etc/resolv.conf", Content: "old"},
	}, EphemeralFiles: []FileConfig{
		{Path: "/etc/resolv.conf", Content: "node", ReadOnly: true},
		{Path: "/etc/extra", Content: "not a network file"},
	}}
	files := cfg.ProtoFiles()
	if len(files) != 3 || files[0].ManagedNetwork || !files[1].ManagedNetwork ||
		files[1].Content != "node" || !files[1].ReadOnly || files[2].ManagedNetwork {
		t.Fatalf("effective files=%+v", files)
	}
}

func TestRestoreNetworkFilesPolicy(t *testing.T) {
	const raw = "restore:\n  prefetch: memory\n  network_files:\n    hosts: \"\"\n    resolv_conf: |\n      nameserver 192.0.2.1\n"
	cfg, presence, err := LoadConfigBytesWithPresence([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	host := restoreHostConfig()
	host.Restore = cfg.Restore
	if err := host.ValidateRestoreHostConfigWithPresence(presence); err != nil {
		t.Fatal(err)
	}
	if err := host.ValidateCold(); err == nil || !strings.Contains(err.Error(), "restore.network_files") {
		t.Fatalf("cold validation=%v", err)
	}
	artifact := validPortableConfig()
	runtime, c0, err := ApplyRestoreRules(artifact, host, presence)
	if err != nil {
		t.Fatal(err)
	}
	got := runtime.Restore.NetworkFiles.Proto()
	if got.Hosts == nil || *got.Hosts != "" || got.ResolvConf == nil || *got.ResolvConf != "nameserver 192.0.2.1\n" {
		t.Fatalf("payload=%+v", got)
	}
	if b, err := MarshalPortableSandboxConfig(c0); err != nil || bytes.Contains(b, []byte("192.0.2.1")) || bytes.Contains(b, []byte("network_files")) {
		t.Fatalf("host input leaked to C0: %s (%v)", b, err)
	}
	b, err := yaml.Marshal(host.Restore)
	if err != nil || !bytes.Contains(b, []byte("hosts: \"\"")) {
		t.Fatalf("clear lost on round-trip: %s (%v)", b, err)
	}
	cfg, _, err = LoadConfigBytesWithPresence([]byte("restore: {network_files: {hosts: sample}}"))
	if err != nil || cfg.Restore.NetworkFiles.Proto().ResolvConf != nil {
		t.Fatalf("omitted field lost: %v", err)
	}
}

func TestRestoreNetworkFilesRejectInvalid(t *testing.T) {
	for _, value := range []string{"null", "{}", "[]", "{hosts: null}", "{resolv_conf: 1}", "{hosts: a, hosts: b}", "{hosts: test, other: unknown}"} {
		if _, _, err := LoadConfigBytesWithPresence([]byte("restore:\n  network_files: " + value + "\n")); err == nil {
			t.Errorf("accepted %q", value)
		}
	}
	host := restoreHostConfig()
	text := "bad\x00"
	host.Restore.NetworkFiles = &RestoreNetworkFiles{Hosts: &text}
	if err := host.ValidateRestoreHostConfig(); err == nil {
		t.Fatal("SDK accepted NUL")
	}
}
