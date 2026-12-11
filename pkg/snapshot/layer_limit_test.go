package snapshot

import (
	"errors"
	"fmt"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/layerlimit"
)

func TestLayerLimitConfigBoundary(t *testing.T) {
	c := Config{Version: SnapshotConfigVersion, SandboxRef: fmt.Sprintf("manifest://%064x", 1000)}
	for i := 0; i < MaxMemoryFromRefs; i++ {
		c.FromRefs = append(c.FromRefs, fmt.Sprintf("manifest://%064x", i+1))
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.FromRefs = append(c.FromRefs, fmt.Sprintf("manifest://%064x", 100))
	if err := c.Validate(); !errors.Is(err, layerlimit.ErrExceeded) {
		t.Fatalf("limit=%v", err)
	}
}
