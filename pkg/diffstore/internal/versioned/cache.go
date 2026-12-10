package versioned

import "container/list"

type cacheEntry struct {
	page    uint64
	data    []byte
	decoded *node
}

type pageCache struct {
	capacity int
	lru      *list.List
	entries  map[uint64]*list.Element
	branches []*cacheEntry
}

func newCache(n int) *pageCache {
	return &pageCache{capacity: n, lru: list.New(), entries: make(map[uint64]*list.Element, n)}
}

// Keep the ordinary LRU eviction order. Active stores can use part of the
// space saved by dropping decoded nodes' raw pages for evicted branches.
// At 512 primary entries, at most 384 more entry arrays fit in 1.5 MiB.
func newStoreCache(n int) *pageCache {
	c := newCache(n)
	c.branches = make([]*cacheEntry, n*3/4)
	return c
}

func (c *pageCache) get(page uint64) ([]byte, bool) {
	e := c.entries[page]
	if e == nil || e.Value.(*cacheEntry).data == nil {
		return nil, false
	}
	c.lru.MoveToFront(e)
	return e.Value.(*cacheEntry).data, true
}

// A collision only discards an optional hit. Check the full physical page
// number on lookup and invalidate this copy even when the LRU has none.
func (c *pageCache) takeBranch(page uint64) *cacheEntry {
	if len(c.branches) != 0 {
		i := page % uint64(len(c.branches))
		if v := c.branches[i]; v != nil && v.page == page {
			c.branches[i] = nil
			return v
		}
	}
	return nil
}

func (c *pageCache) put(page uint64, b []byte) {
	c.takeBranch(page)
	c.insert(&cacheEntry{page: page, data: b})
}

func (c *pageCache) insert(v *cacheEntry) {
	if e := c.entries[v.page]; e != nil {
		e.Value = v
		c.lru.MoveToFront(e)
		return
	}
	if c.lru.Len() < c.capacity {
		c.entries[v.page] = c.lru.PushFront(v)
		return
	}
	e := c.lru.Back()
	if e == nil {
		return
	}
	old := e.Value.(*cacheEntry)
	delete(c.entries, old.page)
	if len(c.branches) != 0 && old.decoded != nil && !old.decoded.leaf {
		c.branches[old.page%uint64(len(c.branches))] = old
	}
	e.Value = v
	c.lru.MoveToFront(e)
	c.entries[v.page] = e
}

func (c *pageCache) getNode(page uint64) (node, bool) {
	if e := c.entries[page]; e != nil {
		v := e.Value.(*cacheEntry)
		if v.decoded == nil {
			return node{}, false
		}
		c.lru.MoveToFront(e)
		return *v.decoded, true
	}
	if v := c.takeBranch(page); v != nil {
		// Reinsert exactly as on a disk miss, including normal eviction.
		c.insert(v)
		return *v.decoded, true
	}
	return node{}, false
}

func (c *pageCache) putNode(page uint64, n node) {
	if e := c.entries[page]; e != nil {
		v := e.Value.(*cacheEntry)
		v.decoded = &n
		if len(c.branches) != 0 {
			// decodeNode owns its entries. A raw reader must miss and
			// reread the original bytes, including any reserved fields.
			v.data = nil
		}
	}
}

func (c *pageCache) remove(page uint64) {
	c.takeBranch(page)
	if e, ok := c.entries[page]; ok {
		delete(c.entries, page)
		c.lru.Remove(e)
	}
}
