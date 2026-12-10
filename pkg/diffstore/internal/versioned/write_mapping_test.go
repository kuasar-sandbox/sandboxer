package versioned

import "testing"

func TestWritePagesReusesValidatedLeaf(t *testing.T) {
	s, _ := newTestStore(t, 128, nil)
	stopTestGC(s)
	blocks := make([]uint64, MaxBatchPages)
	for i := range blocks {
		blocks[i] = uint64(i)
	}
	putPages(t, s, blocks, 1)
	before := s.Stats()
	putPages(t, s, blocks, 2)
	after := s.Stats()
	// A single leaf covers this batch. Allow a descriptor probe per slot,
	// but no second root-to-leaf search for every block.
	probes := after.CacheHits - before.CacheHits + after.CacheMisses - before.CacheMisses
	if probes > 1+MaxBatchPages || after.IndexWritten != before.IndexWritten || after.DataWritten-before.DataWritten != MaxBatchPages*PageSize {
		t.Fatalf("unexpected private overwrite: probes=%d before=%+v after=%+v", probes, before, after)
	}
}

func TestWritePagesMixedMappings(t *testing.T) {
	s, path := newTestStore(t, 128, &[32]byte{9})
	stopTestGC(s)
	putPages(t, s, []uint64{1, 3}, 1)
	if err := s.Checkpoint(ctx, "prior"); err != nil {
		t.Fatal(err)
	}
	putPages(t, s, []uint64{2}, 2)
	slot := func(block uint64) uint64 {
		t.Helper()
		v, err := lookup(storeReader{s}, s.ctrl.Root, block)
		if err != nil || v == 0 {
			t.Fatal(block, v, err)
		}
		return v
	}
	private := slot(2)
	// Two protected mappings, one private mapping and two holes. Keep
	// first-occurrence allocation order, but use the final bytes for 3.
	blocks := []uint64{50, 3, 2, 1, 4, 3}
	pages := make([]Page, len(blocks))
	want := map[uint64][]byte{}
	for i, b := range blocks {
		want[b] = pageFor(b, byte(i+3))
		pages[i] = Page{Block: b, Data: want[b]}
	}
	before := s.Stats()
	if err := s.WritePagesForCache(ctx, pages); err != nil {
		t.Fatal(err)
	}
	if got := s.Stats().DataWritten - before.DataWritten; got != 5*PageSize {
		t.Fatal("duplicate payload writes", got)
	}
	if slot(2) != private || slot(3) != slot(50)+1 || slot(1) != slot(3)+1 || slot(4) != slot(1)+1 {
		t.Fatal("unexpected slot reuse or allocation order")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := Open(path, Options{Key: &[32]byte{9}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	checkActive(t, s, want)
	v, err := s.Export(ctx, "prior")
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	checkView(t, v, map[uint64][]byte{1: pageFor(1, 1), 3: pageFor(3, 1)})
}
