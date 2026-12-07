package artifact

import (
	"encoding/json"
	"sort"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
)

func liveTestRef(t *testing.T, id string) string {
	t.Helper()
	ref, err := manifest.NewLiveRef(manifest.LiveLocator{SandboxID: "s1", CheckpointID: "c1", ArtifactID: id})
	if err != nil {
		t.Fatal(err)
	}
	return ref.String()
}

func TestLiveReportsProjectRuntimeWithoutChangingGraph(t *testing.T) {
	e, s, layer := liveTestRef(t, "E/g1/v1"), liveTestRef(t, "S/g1/v1"), liveTestRef(t, "memory/g1/v1")
	ref, _ := manifest.ParseRef(s)
	ref.Runtime = manifest.RuntimeIdentity{Basename: "runtime.bin", Digest: strings.Repeat("1", 64)}
	annotated := ref.String()
	snapshotRefs := []string{annotated, layer}
	sort.Strings(snapshotRefs)
	inventory := []string{e, s, layer}
	sort.Strings(inventory)
	report := PublishReport{Refs: true, SnapshotRef: annotated, SandboxRef: e, SnapshotRefs: snapshotRefs, SandboxRefs: []string{e}, RemovedRefs: []string{}}
	live, err := NewLivePublishReport(report, inventory, RoleSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(live)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeLivePublishReport(raw, RoleSnapshot)
	if err != nil || got.SnapshotRef != annotated || !got.Live {
		t.Fatalf("decode %s: %+v %v", raw, got, err)
	}
	if _, err := DecodePublishReport(raw, RoleSnapshot); err == nil {
		t.Fatal("ordinary decoder accepted Live fields")
	}
	if _, err := NewLivePublishReport(report, inventory[:2], RoleSnapshot); err == nil {
		t.Fatal("private service inventory omitted a public graph object")
	}
	disk, err := NewLiveDiskReport(DiskReport{Refs: true, DiskRefs: inventory, RemovedRefs: []string{}}, inventory)
	if err != nil {
		t.Fatal(err)
	}
	raw, err = json.Marshal(disk)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeLiveDiskReport(raw); err != nil {
		t.Fatal(err)
	}
}

func TestLiveReportStrictPresenceAndInventory(t *testing.T) {
	e := liveTestRef(t, "E/g1/v1")
	base := map[string]any{"refs": true, "live": true, "sandboxRef": e, "sandboxRefs": []string{e}, "removedRefs": []string{}, "liveRefs": []string{e}}
	for name, change := range map[string]func(map[string]any){
		"missing live":      func(m map[string]any) { delete(m, "live") },
		"null live":         func(m map[string]any) { m["live"] = nil },
		"string live":       func(m map[string]any) { m["live"] = "true" },
		"missing inventory": func(m map[string]any) { delete(m, "liveRefs") },
		"null inventory":    func(m map[string]any) { m["liveRefs"] = nil },
		"empty inventory":   func(m map[string]any) { m["liveRefs"] = []string{} },
		"nonlive inventory": func(m map[string]any) { m["liveRefs"] = []string{"manifest://" + strings.Repeat("a", 64)} },
		"duplicate member":  func(m map[string]any) { m["liveRefs"] = []string{e, e} },
		"source alias": func(m map[string]any) {
			m["sandboxRef"] = e + "@source:A"
			m["sandboxRefs"] = []string{e + "@source:A"}
		},
		"false with live graph": func(m map[string]any) { m["live"] = false; delete(m, "liveRefs") },
		"root only live":        func(m map[string]any) { m["refs"] = false; delete(m, "sandboxRefs"); delete(m, "removedRefs") },
		"unknown field":         func(m map[string]any) { m["future"] = false },
	} {
		t.Run(name, func(t *testing.T) {
			m := map[string]any{}
			for k, v := range base {
				m[k] = v
			}
			change(m)
			raw, _ := json.Marshal(m)
			if _, err := DecodeLivePublishReport(raw, RoleSandbox); err == nil {
				t.Fatalf("accepted %s", raw)
			}
		})
	}
	if _, err := DecodeLivePublishReport([]byte(`{"live":false,"live":false,"refs":false,"sandboxRef":"manifest://`+strings.Repeat("b", 64)+`"}`), RoleSandbox); err == nil {
		t.Fatal("accepted duplicate key")
	}
}

func TestNoLiveReportAndConflictingConstraints(t *testing.T) {
	ordinary := PublishReport{Refs: false, SandboxRef: "manifest://" + strings.Repeat("b", 64)}
	report, err := NewLivePublishReport(ordinary, nil, RoleSandbox)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(report)
	if !strings.Contains(string(raw), `"live":false`) || strings.Contains(string(raw), "liveRefs") {
		t.Fatalf("wrong no-service report %s", raw)
	}
	if _, err := DecodeLivePublishReport(raw, RoleSandbox); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"null", "[]"} {
		bad := strings.TrimSuffix(string(raw), "}") + `,"liveRefs":` + value + `}`
		if _, err := DecodeLivePublishReport([]byte(bad), RoleSandbox); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
	ref := liveTestRef(t, "E/g1/v1")
	if _, err := liveInventory([]string{ref + "@digest:" + strings.Repeat("a", 64), ref + "@hmac:" + strings.Repeat("b", 64)}); err == nil {
		t.Fatal("accepted conflicting constraints")
	}
	if _, err := liveInventory([]string{ref + "@digest:" + strings.Repeat("a", 64), ref + "@digest:" + strings.Repeat("b", 64)}); err == nil {
		t.Fatal("accepted contradictory digest")
	}
}
