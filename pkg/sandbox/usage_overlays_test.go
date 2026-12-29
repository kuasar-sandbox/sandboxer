package sandbox

import (
	"slices"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/vhost"
)

func TestUsageOverlayTopology(t *testing.T) {
	want := []bool{true, false, true, false}
	p := VMParams{owner: &Runtime{deviceSet: &vhost.BackendSet{}, spec: RuntimeSpec{Disks: []RuntimeDiskSpec{
		{Overlay: true}, {}, {Overlay: true}, {Slot: true},
	}}}}
	if got := usageOverlays(p); !slices.Equal(got, want) {
		t.Fatalf("before launch: %v", got)
	}
	p.owner = nil
	p.Disks = []DiskBackend{{Overlay: true}, {}, {Overlay: true}, {Slot: true}}
	if got := usageOverlays(p); !slices.Equal(got, want) {
		t.Fatalf("restore: %v", got)
	}
	p.Disks[0].Overlay = false
	if got := usageOverlays(p); got[0] {
		t.Fatalf("single root: %v", got)
	}
}
