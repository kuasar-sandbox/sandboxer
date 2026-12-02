package config

import (
	"strings"
	"testing"
)

func TestRuntimeAnnotationOnlyAppliesToSnapshotInput(t *testing.T) {
	annotation := "@runtime:runtime.bundle:digest:" + strings.Repeat("a", 64)
	if err := requireRuntimeFileAbs("boot.runtime", "file:///runtime.bundle@digest:"+strings.Repeat("b", 64)+annotation); err == nil {
		t.Fatal("boot.runtime accepted recursive snapshot declaration")
	}
	if _, err := ParseDiffTemplate("manifest://" + strings.Repeat("b", 64) + annotation); err == nil {
		t.Fatal("diff template accepted snapshot declaration")
	}
	if err := validatePortableRef("boot.runtime", "file://runtime.bundle@digest:"+strings.Repeat("b", 64)+annotation, false); err == nil {
		t.Fatal("portable runtime accepted recursive snapshot declaration")
	}
}

func TestRuntimeHostBindingPreservesLiteralAnnotationText(t *testing.T) {
	for _, basename := range []string{
		"sandbox-runtime.erofs", "sandbox-runtime.bundle-26.11.0.B002", "runtime",
		"runtime@runtime-v1", "runtime@runtime:old.bundle:digest:" + strings.Repeat("a", 64),
	} {
		if err := requireRuntimeFileAbs("boot.runtime", "file:///runtimes/"+basename); err != nil {
			t.Fatalf("host binding %q rejected: %v", basename, err)
		}
		if err := validatePortableHostArtifactRef("boot.runtime", "file://"+basename+"@digest:"+strings.Repeat("b", 64)); err != nil {
			t.Fatalf("portable runtime %q rejected: %v", basename, err)
		}
	}
}

func TestPortableRuntimeIdentityPreservesHistoricalNames(t *testing.T) {
	for _, basename := range []string{
		"runtime", "sandbox-runtime.erofs", "sandbox-runtime.bundle-26.11.0.B002",
		"runtime@runtime-v1", "runtime@runtime:old.bundle:digest:" + strings.Repeat("a", 64),
		"runtime\told", "runtime\xff",
	} {
		cfg := validPortableConfig()
		cfg.Boot.Runtime = "file://" + basename + "@digest:" + testSHA2
		raw, err := MarshalPortableSandboxConfig(cfg)
		if err != nil {
			t.Fatalf("marshal historical name %q: %v", basename, err)
		}
		parsed, err := ParsePortableSandboxConfig(raw)
		if err != nil || parsed.Boot.Runtime != cfg.Boot.Runtime {
			t.Fatalf("C0 changed historical runtime %q: %v", basename, err)
		}
	}
}

func TestBaseOnlyDiskConfigurationPreservesLiteralRuntimeMarker(t *testing.T) {
	path := "/layers/disk@runtime:old.bundle:digest:" + strings.Repeat("a", 64)
	raw := "file://" + path
	if err := requireAbsIfFile("boot.root.base", raw); err != nil {
		t.Fatal(err)
	}
	template, err := ParseDiffTemplate(raw)
	if err != nil || template.Ref.Path != path || template.Kind != DiffTemplateRaw {
		t.Fatalf("literal diff template = %+v, %v", template, err)
	}
	disk, err := (DiskV1{Kind: "disk", Version: 1, Base: raw}).NormalizeCreate()
	if err != nil || disk.Base != raw {
		t.Fatalf("literal disk source = %+v, %v", disk, err)
	}
	qualified := raw + "@digest:" + strings.Repeat("b", 64)
	annotation := "@runtime:other.bundle:digest:" + strings.Repeat("c", 64)
	if _, err := ParseDiffTemplate(qualified + annotation); err == nil {
		t.Fatal("diff template accepted a distinguishable snapshot declaration")
	}
}
