package diffstore

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func TestCheckpointWritebackLeavesNextTransactionWritable(t *testing.T) {
	const pages = 2 * MaxBatchPages
	selectGate, writeGate := newWorkerGate(), newWorkerGate()
	cache := testCache(t, pages, pages, cacheHooks{
		beforeSelect: selectGate.wait,
		beforeWrite: func([]*cachePage) error {
			writeGate.wait()
			return nil
		},
	})
	disk := cachedCOW(t, cache, pages, nil, WithCheckpoint("writeback-window", ""))
	defer selectGate.open()
	defer writeGate.open()

	initial := bytes.Repeat([]byte{0x41}, pages*cowBlockSize)
	if _, err := disk.WriteAt(initial, 0); err != nil {
		t.Fatal(err)
	}
	awaitSignal(t, selectGate.entered)
	selectGate.open()
	awaitSignal(t, writeGate.entered)

	// The first transaction cannot complete while the gate is held. An
	// overwrite outside it should still be admitted into the dirty cache.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	update := bytes.Repeat([]byte{0x52}, cowBlockSize)
	offset := int64(MaxBatchPages * cowBlockSize)
	if _, err := disk.WriteAtContext(ctx, update, offset); err != nil {
		t.Fatalf("overwrite outside the first transaction waited for writeback: %v", err)
	}
	checkBudget(t, cache, pages, pages, MaxBatchPages)

	writeGate.open()
	if err := disk.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	copy(initial[offset:], update)
	got := make([]byte, len(initial))
	if err := readFullAt(disk.diff, got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, initial) {
		t.Fatal("backend payload differs after draining both transactions")
	}
}
