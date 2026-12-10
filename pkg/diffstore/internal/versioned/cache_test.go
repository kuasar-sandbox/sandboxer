package versioned

import "testing"

func TestBranchCacheAging(t *testing.T) {
	// An active path outlives a scan of leaves, but a stale path cannot
	// permanently displace the next working set. Views retain plain LRU.
	for _, c := range []*pageCache{newStoreCache(4), newCache(4)} {
		c.put(1, []byte{1})
		c.putNode(1, node{leaf: false})
		for p := uint64(2); p <= 5; p++ {
			c.put(p, []byte{byte(p)})
			c.putNode(p, node{leaf: true})
		}
		if _, ok := c.getNode(1); ok != c.favorBranches {
			t.Fatal("unexpected branch retention", ok, c.favorBranches)
		}
		for p := uint64(6); p < 100; p++ {
			c.put(p, []byte{byte(p)})
			if c.lru.Len() != 4 || len(c.entries) != 4 {
				t.Fatal("changed cache budget")
			}
		}
		for p := uint64(96); p < 100; p++ {
			if b, ok := c.get(p); !ok || b[0] != byte(p) {
				t.Fatalf("stale branch displaced page %d", p)
			}
		}
	}
}

func TestBranchCacheReplacement(t *testing.T) {
	c := newStoreCache(4)
	for p := uint64(1); p <= 4; p++ {
		c.put(p, []byte{1})
		c.putNode(p, node{leaf: false})
	}
	c.put(1, []byte{2})
	if _, ok := c.getNode(1); ok {
		t.Fatal("replacement returned old decoded node")
	}
	if b, ok := c.get(1); !ok || b[0] != 2 {
		t.Fatal("missing replacement bytes")
	}
	c.remove(2)
	if _, ok := c.getNode(2); ok {
		t.Fatal("removed slot retained decoded node")
	}
	c.put(2, []byte{3})
	c.putNode(2, node{leaf: true})
	for _, p := range []uint64{3, 4, 2} {
		c.getNode(p)
	}
	c.put(5, []byte{4})
	if _, ok := c.get(1); ok {
		t.Fatal("replacement inherited old node priority")
	}
	if n, ok := c.getNode(2); !ok || !n.leaf {
		t.Fatal("slot reuse returned stale node")
	}
}

func TestBranchCacheLocalityChange(t *testing.T) {
	c := newStoreCache(cachePages)
	probe := func(page uint64, leaf bool) bool {
		if _, ok := c.getNode(page); ok {
			return true
		}
		c.put(page, []byte{1})
		c.putNode(page, node{leaf: leaf})
		return false
	}
	// A wide traversal warms one leaf under each of 249 branches. Then
	// switch to a disjoint region with only eight branches and 400 leaves.
	for i := uint64(0); i < 249; i++ {
		probe(i, false)
		probe(500+i, true)
	}
	for pass := 0; pass < 2; pass++ {
		for i := uint64(0); i < 400; i++ {
			probe(1000, false)
			pathHit := probe(1001+i/50, false)
			leafHit := probe(2000+i, true)
			if pass == 1 && (!pathHit || !leafHit) {
				t.Fatalf("old branches displaced the new working set at leaf %d", i)
			}
		}
	}
}
