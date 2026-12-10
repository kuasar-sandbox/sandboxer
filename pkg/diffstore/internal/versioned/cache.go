package versioned

import "container/list"

// Limit both the work per eviction and the lifetime of an untouched
// interior node. Stop giving extra turns after a short run with no new
// branch or useful second chance, so stale paths yield to a local scan.
const (
	branchTurns  = 8
	branchBudget = 32
)

type cacheEntry struct {
	page    uint64
	data    []byte
	decoded *node
	chances uint8
}

type pageCache struct {
	capacity      int
	lru           *list.List
	entries       map[uint64]*list.Element
	favorBranches bool
	remaining     uint8
}

func newCache(n int) *pageCache {
	return &pageCache{capacity: n, lru: list.New(), entries: make(map[uint64]*list.Element, n)}
}

// Interior nodes serve many disjoint probes during an active write batch.
// Give them a bounded number of extra turns through the LRU. Old paths
// still age out when the working set changes. Views keep ordinary LRU.
func newStoreCache(n int) *pageCache {
	c := newCache(n)
	c.favorBranches = true
	return c
}

func (c *pageCache) get(page uint64) ([]byte, bool) {
	e, ok := c.entries[page]
	if !ok {
		return nil, false
	}
	c.lru.MoveToFront(e)
	return e.Value.(*cacheEntry).data, true
}

func (c *pageCache) put(page uint64, b []byte) {
	if e, ok := c.entries[page]; ok {
		e.Value = &cacheEntry{page: page, data: b}
		c.lru.MoveToFront(e)
		return
	}
	e := c.lru.PushFront(&cacheEntry{page: page, data: b})
	c.entries[page] = e
	if c.lru.Len() > c.capacity {
		e = c.lru.Back()
		// Bound work even if every entry is an interior node.
		for range branchTurns {
			v := e.Value.(*cacheEntry)
			if c.remaining == 0 || v.chances == 0 {
				break
			}
			c.remaining--
			v.chances--
			c.lru.MoveToFront(e)
			e = c.lru.Back()
		}
		delete(c.entries, e.Value.(*cacheEntry).page)
		c.lru.Remove(e)
	}
}

func (c *pageCache) getNode(page uint64) (node, bool) {
	e, ok := c.entries[page]
	if !ok {
		return node{}, false
	}
	v := e.Value.(*cacheEntry)
	if v.decoded == nil {
		return node{}, false
	}
	c.lru.MoveToFront(e)
	// Refill only when a previously spared branch is actually reused.
	// Repeated root hits must not keep all old paths alive.
	if c.favorBranches && !v.decoded.leaf && v.chances < branchTurns {
		v.chances = branchTurns
		c.remaining = branchBudget
	}
	return *v.decoded, true
}

func (c *pageCache) putNode(page uint64, n node) {
	if e, ok := c.entries[page]; ok {
		v := e.Value.(*cacheEntry)
		v.decoded = &n
		v.chances = 0
		if c.favorBranches && !n.leaf {
			v.chances = branchTurns
			c.remaining = min(c.remaining+1, branchBudget)
		}
	}
}

func (c *pageCache) remove(page uint64) {
	if e, ok := c.entries[page]; ok {
		delete(c.entries, page)
		c.lru.Remove(e)
	}
}
