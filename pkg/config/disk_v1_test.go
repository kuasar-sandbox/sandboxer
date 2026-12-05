package config

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDiskV1StrictSourceAndIdentity(t *testing.T) {
	base := strings.Repeat("a", 64)
	parent := strings.Repeat("b", 64)
	parse := func(raw string) DiskV1 {
		t.Helper()
		var v DiskV1
		if err := json.Unmarshal([]byte(raw), &v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	tmpl := parse(`{"kind":"disk","version":1,"diff_template":"file://empty.ext4@location:seeds"}`)
	if tmpl.Size != nil {
		t.Fatal("size unexpectedly required")
	}
	for _, raw := range []string{`null`, `"manifest://x"`, `{"kind":"disk","version":1,"size":4096}`, `{"kind":"disk","version":1,"version":1,"diff_template":"file:///t"}`, `{"kind":"disk","version":1,"diff_template":"file:///t","size":null}`, `{"kind":"disk","version":1,"diff_template":"file://relative"}`, `{"kind":"disk","version":1,"diff_template":"file:///t","base_from_refs":["x"]}`, `{"Kind":"disk","version":1,"diff_template":"file:///t"}`} {
		var d DiskV1
		if err := json.Unmarshal([]byte(raw), &d); err == nil {
			t.Errorf("accepted invalid input %s", raw)
		}
	}
	d := DiskV1{Kind: "disk", Version: 1, Base: "manifest://" + base, BaseFromRefs: []string{"manifest://" + parent}}
	copy := d
	copy.Base = "file://d.bundle@manifest:" + base + "@location:n"
	if d.Identity() != copy.Identity() {
		t.Fatal("relocated layer identity changed")
	}
	copy.BaseFromRefs = nil
	if d.Identity() == copy.Identity() {
		t.Fatal("parent not included in identity")
	}
}

func TestBindDiskResolvesFrozenBasenamesOnlyWithDescriptorContext(t *testing.T) {
	digest := "@digest:" + strings.Repeat("1", 64)
	raw := []byte(`{"kind":"disk","version":1,"base":"file://top.overlay` + digest + `","base_from_refs":["file://parent.overlay` + digest + `"]}`)
	dir := t.TempDir()
	got, err := ParseBindDisk(raw, dir)
	if err != nil || got.Base != "file://"+dir+"/top.overlay"+digest || len(got.BaseFromRefs) != 1 || got.BaseFromRefs[0] != "file://"+dir+"/parent.overlay"+digest {
		t.Fatalf("resolved %+v: %v", got, err)
	}
	if _, err := ParseBindDisk(raw, ""); err == nil {
		t.Fatal("accepted relative refs on stdin")
	}
	for _, path := range []string{".", "..", "nested/top.overlay", "../top.overlay"} {
		if _, err := ParseBindDisk([]byte(strings.Replace(string(raw), "top.overlay", path, 1)), dir); err == nil {
			t.Fatalf("accepted non-basename descriptor path %q", path)
		}
	}

	for _, spec := range []string{`{"kind":"disk","version":1,"size":33554432}`, `{"kind":"disk","version":1,"diff_template":"file:///template"}`, `{"kind":"disk","version":1,"base":"file:///legacy-absolute"}`} {
		got, err := ParseBindDisk([]byte(spec), dir)
		var want DiskV1
		if e := json.Unmarshal([]byte(spec), &want); e != nil || err != nil || got.Identity() != want.Identity() {
			t.Fatalf("creation %s: got %+v vs %+v: %v %v", spec, got, want, err, e)
		}
	}
}
