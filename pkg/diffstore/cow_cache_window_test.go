package diffstore

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore/internal/versioned"
)

func TestCOWCacheDataWindowOrder(t *testing.T) {
	const size = maxWritebackPages
	for _, tc := range []struct {
		name    string
		batch   int
		options []DiskOption
	}{
		{"v3", size, nil},
		{"v4", versioned.MaxBatchPages, []DiskOption{WithCheckpoint("window", "")}},
	} {
		for _, order := range []string{"reverse", "random"} {
			t.Run(tc.name+"/"+order, func(t *testing.T) {
				gate := newWorkerGate()
				defer gate.open()
				next := 0
				cache := testCache(t, size, size, cacheHooks{
					beforeSelect: gate.wait,
					beforeWrite: func(batch []*cachePage) error {
						if len(batch) != tc.batch {
							return fmt.Errorf("batch at %d has %d pages, want %d", next, len(batch), tc.batch)
						}
						for _, p := range batch {
							if p.key.block != int64(next) {
								return fmt.Errorf("writeback block %d, want %d", p.key.block, next)
							}
							next++
						}
						return nil
					},
				})
				cow := cachedCOW(t, cache, size, nil, tc.options...)
				// The first slot allocations must remain in logical order even
				// when the oldest dirty page is in the last transaction.
				perm := rand.New(rand.NewSource(1729)).Perm(size)
				for i, block := range perm {
					if order == "reverse" {
						block = size - 1 - i
					}
					writePage(t, cow, block, byte(block+1))
				}
				gate.open()
				if err := cow.Drain(context.Background()); err != nil {
					t.Fatal(err)
				}
				if next != size {
					t.Fatalf("wrote %d pages, want %d", next, size)
				}
			})
		}
	}
}

func TestCOWCacheDataWindowInvalidatedAnchor(t *testing.T) {
	const hot, other = maxWritebackPages - 1, maxWritebackPages + 1
	const transactions = maxWritebackPages / versioned.MaxBatchPages
	start, first, refill := newWorkerGate(), newWorkerGate(), newWorkerGate()
	defer start.open()
	defer first.open()
	defer refill.open()
	var calls, otherAt int
	cache := testCache(t, other, other, cacheHooks{
		beforeSelect: func() {
			start.wait()
			if calls == transactions {
				refill.wait()
			}
		},
		beforeWrite: func(pages []*cachePage) error {
			calls++
			if calls == 1 && pages[0].key.block == 0 {
				first.wait()
			}
			for _, p := range pages {
				if p.key.block == other {
					otherAt = calls
				}
			}
			return nil
		},
	})
	cow := cachedCOW(t, cache, other+1, nil, WithCheckpoint("fair", ""))
	writePage(t, cow, hot, 1)
	writePage(t, cow, other, 2)
	prefix := patternedBytes(hot * cowBlockSize)
	if _, err := cow.WriteAt(prefix, 0); err != nil {
		t.Fatal(err)
	}
	start.open()
	awaitSignal(t, first.entered)
	checkBudget(t, cache, other, other, versioned.MaxBatchPages)
	// The oldest page is last in logical order. Repeatedly replacing it
	// must not let a refilled prefix win every window ahead of "other".
	for range 2 {
		if err := cow.Discard(hot*cowBlockSize, cowBlockSize); err != nil {
			t.Fatal(err)
		}
		writePage(t, cow, hot, 3)
	}
	first.open()
	awaitSignal(t, refill.entered)
	if _, err := cow.WriteAt(prefix, 0); err != nil {
		t.Fatal(err)
	}
	refill.open()
	if err := cow.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if otherAt != transactions+1 {
		t.Fatalf("block %d written in transaction %d, want %d", other, otherAt, transactions+1)
	}
}

// Race coverage: writers may mutate both sides of the frozen transaction
// while the worker advances through the same logical window.
func TestRaceCOWCacheDataWindow(t *testing.T) {
	const size, batch = maxWritebackPages, versioned.MaxBatchPages
	start, second := newWorkerGate(), newWorkerGate()
	defer start.open()
	defer second.open()
	waiting := make(chan struct{}, 1)
	calls := 0
	cache := testCache(t, size, size, cacheHooks{
		beforeSelect: start.wait,
		beforeWrite: func(pages []*cachePage) error {
			calls++
			if calls == 2 || len(pages) > batch {
				second.wait()
			}
			// A new write to the discarded block cannot jump ahead of
			// unchanged pages by inheriting its old place in the window.
			if calls == 3 && pages[0].key.block != 2*batch+2 {
				return fmt.Errorf("resumed window at block %d, want %d", pages[0].key.block, 2*batch+2)
			}
			return nil
		},
		waiting: func() {
			select {
			case waiting <- struct{}{}:
			default:
			}
		},
	})
	cow := cachedCOW(t, cache, size, nil, WithCheckpoint("window", ""))
	want := patternedBytes(size * cowBlockSize)
	if _, err := cow.WriteAt(want, 0); err != nil {
		t.Fatal(err)
	}
	start.open()
	awaitSignal(t, second.entered)
	checkBudget(t, cache, size, size-batch, batch)

	// Turn the original anchor and a future page into Zero. Mutate Data
	// on both sides of the frozen batch and change one future Zero back
	// to Data before the current transaction completes.
	done := make(chan error, 1)
	go func() {
		for _, block := range []int{0, 2 * batch} {
			off := block * cowBlockSize
			n := cowBlockSize
			if block != 0 {
				n *= 2
			}
			if err := cow.Discard(int64(off), int64(n)); err != nil {
				done <- err
				return
			}
			clear(want[off : off+n])
		}
		for _, block := range []int{1, 2*batch + 1, 2*batch + 2} {
			off := block * cowBlockSize
			want[off] = 0xde
			if _, err := cow.WriteAt([]byte{0xde}, int64(off)); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	if err := awaitError(t, done); err != nil {
		t.Fatal(err)
	}
	checkBudget(t, cache, size, size-batch+2, batch)
	go func() {
		_, err := cow.WriteAt([]byte{0xfa}, batch*cowBlockSize)
		done <- err
	}()
	awaitSignal(t, waiting)
	checkRead(t, cow, batch, want[batch*cowBlockSize:(batch+1)*cowBlockSize])
	second.open()
	if err := awaitError(t, done); err != nil {
		t.Fatal(err)
	}
	want[batch*cowBlockSize] = 0xfa
	if err := cow.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	checkBudget(t, cache, size-2, 0, 0)
	got := make([]byte, len(want))
	if _, err := cow.diff.ReadAt(got, 0); err != nil || !bytes.Equal(got, want) {
		t.Fatal("persisted window mismatch", err)
	}
}
