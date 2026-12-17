package live

import (
	"context"
	"slices"
	"sort"
	"sync"

	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/internal/livepriority"
	"golang.org/x/sync/errgroup"
)

const (
	layoutHeader = "Kuasar-Live-Layout"
	rangeLayout  = "ranges-v1"
	layoutWindow = 128 << 20
	layoutBudget = 10 + 9*MaxRuns
)

// layoutCache belongs to one authenticated object, not one registration.
// Gaps are unknown, even when surrounded by two identical kinds of run.
type layoutCache struct {
	mu      sync.RWMutex
	runs    []layoutRun
	covered uint64
	window  uint64 // last useful batch span on a fragmented source
	err     error
}

// Scale the next batch to a measured short prefix. Otherwise, when a
// 128 MiB request yields only 1024 pages, a small fragmented disk could
// still pay an RTT for every remaining page of layout.
func (c *layoutCache) observe(span, requested uint64, runs int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if span < requested {
		next := max(4096, span&^4095)
		if c.window == 0 || next < c.window {
			c.window = next
		}
	} else if requested == c.window && runs <= MaxRuns/8 {
		// Grow at most once per batch of equal-width windows. Replies from
		// earlier, larger requests cannot undo a recent fragmentation signal.
		c.window = min(layoutWindow, 2*c.window)
	}
}

func (c *layoutCache) complete(size uint64) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.err == nil && c.covered == size
}

// localSnapshot detaches the verified intervals from the transport pump.
// Once fully covered, add only compares overlapping data and cannot change
// any interval. Share that immutable slice on the normal completed path.
// A partial handoff copies just the known runs, never querying a gap.
func (c *layoutCache) localSnapshot(size uint64) (*layoutCache, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.err != nil {
		return nil, c.err
	}
	runs := c.runs
	if c.covered != size {
		runs = slices.Clone(runs)
	}
	return &layoutCache{runs: runs, covered: c.covered}, nil
}

func (c *layoutCache) fail(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err == nil {
		c.err = err
	}
}

// lookup returns a known run or the next known boundary after a miss.
func (c *layoutCache) lookup(off, end uint64) (layoutRun, bool, error) {
	return c.find(off, end, false)
}

func (c *layoutCache) find(off, end uint64, capture bool) (layoutRun, bool, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	i := sort.Search(len(c.runs), func(i int) bool { return c.runs[i].end > off })
	if i < len(c.runs) {
		r := c.runs[i]
		if r.start <= off {
			// A byte-sized foreground probe can end in the middle of a
			// presence page. Resolve the unknown edge before advertising a
			// run boundary to a page-based capture or digest encoder.
			if r.end < end && r.end%4096 != 0 && (i+1 == len(c.runs) || c.runs[i+1].start > r.end) {
				if !capture && i+1 < len(c.runs) {
					end = min(end, c.runs[i+1].start)
				}
				return layoutRun{start: r.end, end: end}, false, c.err
			}
			r.start = off
			r.end = min(end, r.end)
			return r, true, c.err
		}
		if !capture {
			end = min(end, r.start)
		}
	}
	return layoutRun{start: off, end: end}, false, c.err
}

// add installs a validated contiguous prefix atomically. Check every overlap
// before replacing any part of the old layout, including both clipped edges.
func (c *layoutCache) add(page []layoutRun) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	start, end := page[0].start, page[len(page)-1].end
	i := sort.Search(len(c.runs), func(i int) bool { return c.runs[i].end > start })
	j := i
	added := end - start
	for k := 0; j < len(c.runs) && c.runs[j].start < end; j++ {
		old := c.runs[j]
		added -= min(end, old.end) - max(start, old.start)
		for page[k].end <= old.start {
			k++
		}
		for n := k; n < len(page) && page[n].start < old.end; n++ {
			if page[n].kind != old.kind {
				c.err = ErrProtocol
				return c.err
			}
		}
	}
	if added == 0 {
		return nil
	}
	if j > i {
		page[0].start = min(c.runs[i].start, start)
		page[len(page)-1].end = max(c.runs[j-1].end, end)
	}
	// Keep one logical run across query boundaries and physical splits.
	if i > 0 && c.runs[i-1].end == page[0].start && c.runs[i-1].kind == page[0].kind {
		i--
		page[0].start = c.runs[i].start
	}
	last := &page[len(page)-1]
	if j < len(c.runs) && last.end == c.runs[j].start && last.kind == c.runs[j].kind {
		last.end = c.runs[j].end
		j++
	}
	merged := page[:0]
	for _, r := range page {
		if n := len(merged); n != 0 && merged[n-1].kind == r.kind {
			merged[n-1].end = r.end
		} else {
			merged = append(merged, r)
		}
	}
	c.runs = slices.Replace(c.runs, i, j, merged...)
	c.covered += added
	return nil
}

func (s *Source) fetchLayout(ctx context.Context, off, end uint64) error {
	priority := readPriority(ctx)
	query := func(ctx context.Context, start, stop uint64) error {
		_, err := s.session.request(ctx, readKey{source: s, offset: start, length: uint32(stop - start), mode: runsOnly}, priority)
		return err
	}
	if priority == 0 {
		return query(ctx, off, carrier.LayoutWindowEnd(off, end, 64<<10))
	}
	// A forwarded background request can acquire a foreground waiter at
	// any time. Only its own lookup should inherit that promotion.
	if livepriority.Demand(ctx) != nil {
		return query(ctx, off, carrier.LayoutWindowEnd(off, end, layoutWindow))
	}
	// A sequential capture has to visit the whole object. Pipeline independent
	// windows in one registration; any short prefix is resumed at the next miss.
	s.ranges.mu.RLock()
	width := s.ranges.window
	s.ranges.mu.RUnlock()
	if width == 0 {
		width = layoutWindow
	}
	g, ctx := errgroup.WithContext(ctx)
	for range 8 {
		if off >= s.Size() {
			break
		}
		start := off
		off = carrier.LayoutWindowEnd(off, s.Size(), width)
		stop := off
		r, hit, err := s.ranges.find(start, stop, true)
		if err != nil {
			g.Go(func() error { return err })
			break
		}
		if !hit {
			g.Go(func() error { return query(ctx, r.start, r.end) })
		}
	}
	return g.Wait()
}
