package diffstore

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"testing"
)

// Block the first cache write after freezing. The versioned backend is
// still usable, so no scheduler timing or artificial sleeps are needed.
func TestCheckpointReadOverlapLimitsOneDataSelection(t *testing.T) {
	const count = 224
	for _, tc := range []struct {
		name                      string
		capacity                  int
		backend, direct, pressure bool
		want                      []int
	}{
		{"hit", count, false, false, false, []int{64, 64, 64, 32}},
		{"read", count, true, false, false, []int{64, 32, 64, 64}},
		{"direct", count, true, true, false, []int{64, 32, 64, 64}},
		{"one-free", count + 1, true, false, false, []int{64, 64, 64, 32}},
		{"direct-room", 256, true, true, false, []int{64, 64, 64, 32}},
		{"retry", count + 1, true, true, true, []int{64, 32, 32, 64, 64}},
	} {
		t.Run(tc.name, func(t *testing.T) {

			ctx := context.Background()
			selectGate, writeGate := newWorkerGate(), newWorkerGate()
			defer selectGate.open()
			defer writeGate.open()
			c := testCache(t, tc.capacity, tc.capacity, cacheHooks{beforeSelect: selectGate.wait})
			disk := cachedCOW(t, c, 256, nil, WithCheckpoint("overlap", "base"))
			if err := disk.WaitMaterialized(ctx); err != nil {
				t.Fatal(err)
			}
			d := disk.versions
			base := disk.diff
			var sizes []int
			var failed []pageWrite
			next := uint64(0)
			disk.diff = &cachePressureBackend{diffBackend: base, write: func(ctx context.Context, pages []pageWrite) error {
				if pages[0].Zero {
					return base.writePages(ctx, pages)
				}
				sizes = append(sizes, len(pages))
				if len(sizes) == 1 {
					writeGate.wait()
				}
				if len(sizes) == 2 && d.readOverlap.Load() {
					return fmt.Errorf("overlap hint survived the next Data selection")
				}
				if tc.pressure && len(sizes) == 2 {
					failed = slices.Clone(pages)
					return cachePressureError()
				}
				if tc.pressure && len(sizes) == 3 {
					if len(failed) != len(pages) {
						return fmt.Errorf("retry changed length")
					}
					for i, p := range pages {
						if p.Block != failed[i].Block || &p.Data[0] != &failed[i].Data[0] {
							return fmt.Errorf("retry changed page %d", i)
						}
					}
				}
				for _, p := range pages {
					if p.Block != next {
						return fmt.Errorf("write block %d, want %d", p.Block, next)
					}
					next++
				}
				return base.writePages(ctx, pages)
			}}
			want := patternedBytes(count * cowBlockSize)
			if _, err := disk.WriteAt(want, 0); err != nil {
				t.Fatal(err)
			}
			// Give the retry path one accepted Zero cohort to process.
			if tc.pressure {
				if err := disk.Discard(count*cowBlockSize, cowBlockSize); err != nil {
					t.Fatal(err)
				}
			}
			selectGate.open()
			awaitSignal(t, writeGate.entered)
			if !d.writingData.Load() {
				t.Fatal("first write not marked active")
			}
			for i := 0; i < 3; i++ {
				buf := make([]byte, cowBlockSize)
				switch {
				case tc.direct:
					if err := d.withDirectRead(len(buf), 255*cowBlockSize, func(p []byte) error { return nil }); err != nil {
						t.Fatal(err)
					}
				case tc.backend:
					if _, err := d.ReadAt(buf, 255*cowBlockSize); err != nil {
						t.Fatal(err)
					}
				default:
					if _, err := disk.ReadAt(buf, 0); err != nil || !bytes.Equal(buf, want[:len(buf)]) {
						t.Fatal("frozen read", err)
					}
				}
			}
			writeGate.open()
			if err := disk.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(sizes, tc.want) || d.writingData.Load() || d.readOverlap.Load() {
				t.Fatalf("batches %v want %v", sizes, tc.want)
			}
			got := make([]byte, len(want))
			if _, err := base.ReadAt(got, 0); err != nil || !bytes.Equal(got, want) {
				t.Fatal("committed data mismatch", err)
			}
			if err := disk.Checkpoint(ctx, "after"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// After discard invalidates the last pending block, the next selection can
// be Zero-only. That transaction must not consume the Data read hint.
func TestCheckpointReadOverlapSurvivesDiscardedPlan(t *testing.T) {
	ctx := context.Background()
	selectGate, writeGate := newWorkerGate(), newWorkerGate()
	defer selectGate.open()
	defer writeGate.open()
	afterZero := newWorkerGate()
	defer afterZero.open()
	selections := 0
	cache := testCache(t, 129, 129, cacheHooks{beforeSelect: func() {
		selections++
		switch selections {
		case 1:
			selectGate.wait()
		case 3:
			afterZero.wait()
		}
	}})
	disk := cachedCOW(t, cache, 192, nil, WithCheckpoint("discard-overlap", "base"))
	if err := disk.WaitMaterialized(ctx); err != nil {
		t.Fatal(err)
	}
	d, backend := disk.versions, disk.diff
	var batches []int
	disk.diff = &cachePressureBackend{diffBackend: backend, write: func(ctx context.Context, pages []pageWrite) error {
		n := len(pages)
		if pages[0].Zero {
			n = -n
		}
		batches = append(batches, n)
		if len(batches) == 1 {
			writeGate.wait()
		}
		return backend.writePages(ctx, pages)
	}}
	want := patternedBytes(129 * cowBlockSize)
	if _, err := disk.WriteAt(want[:65*cowBlockSize], 0); err != nil {
		t.Fatal(err)
	}
	selectGate.open()
	awaitSignal(t, writeGate.entered)
	if _, err := d.ReadAt(make([]byte, cowBlockSize), 191*cowBlockSize); err != nil {
		t.Fatal(err)
	}
	if !d.readOverlap.Load() {
		t.Fatal("missing overlap before discard")
	}
	if err := disk.Discard(64*cowBlockSize, cowBlockSize); err != nil {
		t.Fatal(err)
	}
	clear(want[64*cowBlockSize : 65*cowBlockSize])
	if _, err := disk.WriteAt(want[65*cowBlockSize:], 65*cowBlockSize); err != nil {
		t.Fatal(err)
	}
	writeGate.open()
	awaitSignal(t, afterZero.entered)
	if !d.readOverlap.Load() {
		t.Fatal("Zero consumed the Data hint")
	}
	// Committing Zero releases one cache slot. Shrink to the remaining
	// pages so the next selection must use the new, full capacity.
	if ok, err := cache.TryResizeCapacity(128 * cowBlockSize); err != nil || !ok {
		t.Fatal("resize after Zero", ok, err)
	}
	afterZero.open()
	if err := disk.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if n, err := d.ReadAt(got, 0); err != nil || n != len(got) || !bytes.Equal(got, want) {
		t.Fatalf("readback after discard: %d, %v", n, err)
	}
	if !slices.Equal(batches, []int{64, -1, 32, 32}) {
		t.Fatalf("discarded plan consumed the next Data limit: %v", batches)
	}
}
