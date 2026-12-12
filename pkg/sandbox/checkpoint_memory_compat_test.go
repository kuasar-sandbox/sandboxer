package sandbox

import (
	"bytes"
	"context"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

func TestCheckpointVersionKeepsLegacyPartialPagesExternal(t *testing.T) {
	ctx := context.Background()
	full := sparse.Dense(bytes.NewReader(bytes.Repeat([]byte{1}, 8192)), 8192)
	candidate, err := sparse.NewSource(bytes.NewReader(bytes.Repeat([]byte{1}, 8192)), 8192,
		[]sparse.Extent{{Offset: 0, Size: 11}, {Offset: 23, Size: 8192 - 23}})
	if err != nil {
		t.Fatal(err)
	}
	selected, err := snapshot.SelectMemory(full, candidate)
	if err != nil {
		t.Fatal(err)
	}
	// Copying the selected bytes into a whole page would also replace the holes,
	// losing the baseline. Both full-view and dirty-hint checks must preserve this.
	for _, sources := range [][]sparse.Source{{selected, full}, {full, selected}} {
		aligned, err := checkpointMemoryPageAligned(ctx, sources...)
		if err != nil || aligned {
			t.Fatalf("sub-page legacy layer may merge: %v %v", aligned, err)
		}
	}
	aligned, err := checkpointMemoryPageAligned(ctx, full)
	if err != nil || !aligned {
		t.Fatalf("complete pages cannot merge: %v %v", aligned, err)
	}
}
