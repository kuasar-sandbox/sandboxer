package versioned

import "testing"

func TestStoreCacheBranchRecovery(t *testing.T) {
	// Two primary entries and one spare force branches 1 and 2 to
	// collide. Recovering 1 must make room for 2 in the same spare.
	plain, store := newCache(2), newStoreCache(2)
	for i, step := range []struct {
		page               uint64
		plainHit, storeHit bool
	}{
		{1, false, false},
		{2, false, false},
		{3, false, false},
		{1, false, true},
		{1, true, true},
		{2, false, true},
		{3, false, false}, // Recovering 2 evicted leaf 3, just like a miss.
		{2, true, true},
		{4, false, false},
		{1, false, true}, // Unrelated misses must not consume the spare.
	} {
		for _, c := range []*pageCache{plain, store} {
			want := step.plainHit
			if c == store {
				want = step.storeHit
			}
			p := step.page
			n, ok := c.getNode(p)
			if ok != want {
				t.Fatalf("step %d store=%t page=%d hit=%t, want %t", i, c == store, p, ok, want)
			}
			if !ok {
				c.put(p, []byte{byte(p)})
				c.putNode(p, node{leaf: p > 2, entries: []entry{{key: p, slot: p}}})
			} else if n.leaf != (p > 2) || len(n.entries) != 1 || n.entries[0].key != p {
				t.Fatalf("step %d page=%d returned wrong node %+v", i, p, n)
			}
		}
	}
}

func TestStoreCacheBranchInvalidation(t *testing.T) {
	for _, action := range []string{"remove", "replace"} {
		t.Run(action, func(t *testing.T) {
			c := newStoreCache(2)
			c.put(1, []byte{1})
			c.putNode(1, node{leaf: false})
			c.put(2, []byte{2})
			c.put(3, []byte{3})
			// The old branch is now outside the primary LRU. A freed
			// slot or a newly committed page must invalidate it there.
			if action == "remove" {
				c.remove(1)
				if _, ok := c.getNode(1); ok {
					t.Fatal("removed branch still cached")
				}
			}
			c.put(1, []byte{4})
			if _, ok := c.getNode(1); ok {
				t.Fatal("replacement inherited old decoded node")
			}
			c.putNode(1, node{leaf: true})
			c.put(4, []byte{5})
			c.put(5, []byte{6})
			if _, ok := c.getNode(1); ok {
				t.Fatal("evicting the replacement leaf exposed a stale node")
			}
		})
	}
}

func TestStoreCacheDecodedPage(t *testing.T) {
	store, view := newStoreCache(4), newCache(4)
	for _, c := range []*pageCache{store, view} {
		c.put(1, []byte{1})
		c.putNode(1, node{leaf: true})
		if b, ok := c.get(1); ok != (c == view) || ok && (len(b) != 1 || b[0] != 1) {
			t.Fatalf("view=%t raw hit=%t data=%v", c == view, ok, b)
		}
		if n, ok := c.getNode(1); !ok || !n.leaf {
			t.Fatal("decoded node lost after raw lookup")
		}
		c.put(1, []byte{2})
		if _, ok := c.getNode(1); ok {
			t.Fatal("decoded node survived a raw replacement")
		}
		if b, ok := c.get(1); !ok || len(b) != 1 || b[0] != 2 {
			t.Fatal("missing replacement bytes")
		}
	}
}
