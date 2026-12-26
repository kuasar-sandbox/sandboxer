package snapshot

import (
	"bytes"
	"strings"
	"testing"
)

const snapshotConfigTestKey = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func TestSnapshotConfigCanonicalStrictSchema(t *testing.T) {
	cfg := &Config{Version: 1, SandboxRef: "manifest://" + snapshotConfigTestKey,
		FromRefs: []string{"file://parent.snapshot@digest:" + snapshotConfigTestKey}}
	a, err := MarshalConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	b, err := MarshalConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a, b) {
		t.Fatal("snapshot config encoding is not deterministic")
	}
	parsed, err := ParseConfig(a)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.SandboxRef != cfg.SandboxRef || len(parsed.FromRefs) != 1 {
		t.Fatalf("parsed = %#v", parsed)
	}
	for _, raw := range []string{
		"version: 1\nsandbox_ref: manifest://" + snapshotConfigTestKey + "\nboot: {}\n",
		"version: 1\nversion: 1\nsandbox_ref: manifest://" + snapshotConfigTestKey + "\n",
		"version: 2\nsandbox_ref: manifest://" + snapshotConfigTestKey + "\n",
	} {
		if _, err := ParseConfig([]byte(raw)); err == nil {
			t.Fatalf("accepted invalid snapshot config:\n%s", raw)
		}
	}
}

func TestSnapshotConfigRejectsNonPortableAndDuplicateRefs(t *testing.T) {
	for _, cfg := range []*Config{
		{Version: 1, SandboxRef: "file:///tmp/root.sandbox@digest:" + snapshotConfigTestKey},
		{Version: 1, SandboxRef: "manifest://" + snapshotConfigTestKey, FromRefs: []string{"self"}},
		{Version: 1, SandboxRef: "manifest://" + snapshotConfigTestKey,
			FromRefs: []string{"manifest://" + snapshotConfigTestKey, "manifest://" + snapshotConfigTestKey}},
	} {
		if err := cfg.Validate(); err == nil || strings.TrimSpace(err.Error()) == "" {
			t.Fatalf("Validate(%#v) = %v", cfg, err)
		}
	}
}

func TestSnapshotExecutorWireIdentity(t *testing.T) {
	for _, tc := range []struct{ field, raw, effective string }{
		{"", "", "kvm"}, {"executor: kvm\n", "kvm", "kvm"}, {"executor: gvisor\n", "gvisor", "gvisor"},
	} {
		input := []byte("version: 1\n" + tc.field + "sandbox_ref: manifest://" + snapshotConfigTestKey + "\n")
		cfg, err := ParseConfig(input)
		if err != nil || cfg.Executor != tc.raw || cfg.EffectiveExecutor() != tc.effective {
			t.Fatalf("parse %q: %#v, %v", input, cfg, err)
		}
		out, err := MarshalConfig(cfg)
		if err != nil || !bytes.Equal(input, out) {
			t.Fatalf("canonical %q: %q %v", input, out, err)
		}
	}
	for _, field := range []string{"", "null", "~", `""`, "auto", "KVM", "true", "0", "[kvm]", "{}", "!unknown kvm", "gvisor\nexecutor: kvm", `" kvm"`} {
		if _, err := ParseConfig([]byte("version: 1\nexecutor: " + field + "\nsandbox_ref: manifest://" + snapshotConfigTestKey + "\n")); err == nil {
			t.Errorf("accepted executor %q", field)
		}
	}
	if _, err := MarshalConfig(&Config{Version: 1, Executor: "auto", SandboxRef: "manifest://" + snapshotConfigTestKey}); err == nil {
		t.Fatal("serialized auto")
	}
}
