package snapshot

import (
	"strings"
	"testing"
)

func TestConfigRejectsRuntimeMetadataInContentGraph(t *testing.T) {
	base := "manifest://" + strings.Repeat("a", 64)
	annotated := base + "@runtime:runtime.bundle:digest:" + strings.Repeat("b", 64)
	for _, cfg := range []Config{
		{Version: 1, SandboxRef: annotated},
		{Version: 1, SandboxRef: base, FromRefs: []string{annotated}},
	} {
		if _, err := MarshalConfig(&cfg); err == nil {
			t.Fatalf("runtime metadata accepted in immutable content: %+v", cfg)
		}
	}
}

func TestTakeRejectsInvalidRuntimeIdentityBeforePause(t *testing.T) {
	digest := strings.Repeat("a", 64)
	for _, raw := range []string{
		"file://runtime@digest:bad",
		"file://runtime@digest:" + strings.Repeat("A", 64),
		"file://runtime@hmac:" + digest,
		"file://runtime@digest:" + digest + "@runtime:old.bundle:digest:" + digest,
		"file://runtime@runtime-old@digest:bad",
	} {
		portable := exportTestPortable(t)
		portable.Boot.Runtime = raw
		_, err := Take(Sources{SandboxID: "invalid-runtime", APISock: "/must-not-dial", StagingDir: t.TempDir(), MemfdFD: 0, PortableConfig: portable}, nil, false)
		if err == nil || !strings.Contains(err.Error(), "snapshot C0") {
			t.Fatalf("invalid C0 %q was not rejected before capture: %v", raw, err)
		}
	}
}
