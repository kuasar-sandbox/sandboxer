package sandbox

import (
	"bytes"
	"context"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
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

// Count the bitmap range requested before a lower layer clips the result.
// Elapsed time depends on the machine and cannot establish the work bound.
type alignmentProbe struct {
	sparse.Source
	calls, requested, longest uint64
}

func (s *alignmentProbe) RunAt(off, limit uint64) (sparse.Run, error) {
	s.calls++
	s.requested += limit
	s.longest = max(s.longest, limit)
	return s.Source.RunAt(off, limit)
}

func TestCheckpointAlignmentLayeredLookahead(t *testing.T) {
	const page = diffstore.PageSize
	const window = diffstore.MaxPresencePages * page
	const size = 16 * window
	bits := make([]byte, size/page/8)
	bits[0] = 1
	top, _, err := snapshot.CaptureMemory(bytes.NewReader(nil), &memory.CaptureView{
		Size: size, Materialized: bits, Dirty: bits, Released: make([]byte, len(bits)),
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		stride  uint64
		partial bool
	}{
		{"single pages", 2 * page, false},
		{"isolated data in long holes", window, false},
		{"legacy partial page after short runs", 2 * page, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var holes []sparse.Extent
			for off := uint64(page); off < size; off += tc.stride {
				holes = append(holes, sparse.Extent{Offset: off, Size: tc.stride - page})
			}
			if tc.partial {
				holes[len(holes)-1].Size--
			}
			base, err := sparse.NewSource(bytes.NewReader(nil), size, holes)
			if err != nil {
				t.Fatal(err)
			}
			probe := &alignmentProbe{Source: top}
			view := fetch.NewLayered(carrier.WithOwner(probe, nil), carrier.WithOwner(base, nil))
			defer view.Close()
			aligned, err := checkpointMemoryPageAligned(context.Background(), view)
			if err != nil || aligned == tc.partial {
				t.Fatalf("aligned=%t err=%v", aligned, err)
			}
			if probe.longest > window || probe.requested > 2*size+2*window {
				t.Fatalf("excessive lookahead: longest=%d total=%d size=%d", probe.longest, probe.requested, size)
			}
			if probe.calls > 2*size/tc.stride {
				t.Fatalf("split %d aligned extents into %d probes", 2*size/tc.stride, probe.calls)
			}
		})
	}
}
