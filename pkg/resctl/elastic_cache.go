package resctl

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
)

const (
	cacheBudgetUnit           = uint64(4 << 20)
	cacheMaxBatch             = uint64(32 << 20)
	cachePhysicalBatch        = uint64(1 << 20)
	cachePhysicalReclaimBatch = uint64(256 << 10)
	defaultCacheIdleAfter     = 10 * time.Second
	cacheIdleTick             = time.Second
	cacheRetryWait            = 250 * time.Millisecond
	cacheRateSampleInterval   = 25 * time.Millisecond
	cacheMaxLookahead         = uint64(128 << 20)
)

// NewCacheWithBudget returns the existing fixed cache when the controller is
// absent or predates cache grants. On negotiated nodes it acquires the initial
// host memory grant before touching a single payload page, and returns a
// lifetime-bound stop function for the autonomous cache budget loop.
func NewCacheWithBudget(ctx context.Context, hooks *ControllerHooks, maximum, maxDirty, maxDirtyPerDisk uint64, idleAfter ...time.Duration) (*diffstore.Cache, func(), error) {
	cacheOptions := []diffstore.CacheOption{diffstore.WithPerDiskDirtyLimit(maxDirtyPerDisk)}
	if hooks == nil || !hooks.CacheSupported() {
		cache, err := diffstore.NewCache(maximum, maxDirty, cacheOptions...)
		return cache, func() {}, err
	}
	cleanIdleAfter := defaultCacheIdleAfter
	if len(idleAfter) > 0 {
		cleanIdleAfter = idleAfter[0]
	}
	if cleanIdleAfter <= 0 {
		return nil, nil, fmt.Errorf("cache_idle_after must be positive")
	}
	first := min(maximum, cacheBudgetUnit)
	if first == 0 {
		return nil, nil, fmt.Errorf("cache maximum is zero")
	}
	startCtx, cancelStart := context.WithTimeout(ctx, 30*time.Second)
	defer cancelStart()
	granted := hooks.CacheReservation()
	if granted > first {
		return nil, nil, fmt.Errorf("pregranted cache %d above initial %d", granted, first)
	}
	for granted < first {
		if err := startCtx.Err(); err != nil {
			return nil, nil, fmt.Errorf("initial cache budget: %w", err)
		}
		delta, next, _, cooldown, err := hooks.RequestCacheBudget(granted, first-granted)
		if err == nil {
			if next != granted+delta {
				return nil, nil, fmt.Errorf("invalid initial cache grant baseline")
			}
			granted = next
		}
		if granted >= first {
			break
		}
		wait := max(cacheRetryWait, cooldown)
		t := time.NewTimer(wait)
		select {
		case <-startCtx.Done():
			t.Stop()
			return nil, nil, fmt.Errorf("initial cache budget: %w", startCtx.Err())
		case <-t.C:
		}
	}
	cache, err := diffstore.NewElasticCache(maximum, maxDirty, first, cacheOptions...)
	if err != nil {
		// Construction has already closed its transient backing on failure;
		// therefore even after a lost release reply this lower baseline is safe.
		_, _, _, _, _ = hooks.RequestCacheBudget(0, 0)
		return nil, nil, err
	}
	life, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	controller := &elasticCacheController{
		cache: cache, hooks: hooks, ctx: life,
		wake: make(chan struct{}, 1), growth: first, idleAfter: cleanIdleAfter,
	}
	controller.updateWatermark(first)
	go func() { defer close(done); controller.run() }()
	var once sync.Once
	stop := func() {
		once.Do(cancel)
		<-done
	}
	return cache, stop, nil
}

type elasticCacheController struct {
	cache              *diffstore.Cache
	hooks              *ControllerHooks
	ctx                context.Context
	wake               chan struct{}
	growth             uint64
	growAfter          time.Time
	retryTimer         *time.Timer
	retryWindow        time.Duration
	rate               cacheAdmissionRate
	watermark          uint64
	lastDemand         uint64
	pendingGrowth      bool
	moreIdleReclaim    bool
	pendingAck         uint64
	idleAfter          time.Duration
	reclaimObserved    diffstore.BudgetSnapshot
	reclaimObservedSet bool
	reclaimObservation uint64
	reclaimIntentSeq   uint64
	reclaimProbeIntent uint64
	reclaimZero        bool
	reclaimProbeAfter  time.Time
}

// Demand counts admitted 4 KiB pages, including replacement at full capacity.
// Sample it on the budget worker so foreground I/O never needs to read a clock.
type cacheAdmissionRate struct {
	at             time.Time
	pages          uint64
	bytesPerSecond float64
}

func (r *cacheAdmissionRate) observe(now time.Time, pages uint64) {
	elapsed := now.Sub(r.at)
	if !r.at.IsZero() && elapsed < cacheRateSampleInterval {
		return
	}
	r.bytesPerSecond = 0
	if !r.at.IsZero() && elapsed <= cacheIdleTick {
		r.bytesPerSecond = float64(pages-r.pages) * diffstore.PageSize / elapsed.Seconds()
	}
	r.at, r.pages = now, pages
}

func cacheGrowthMargin(capacity, lastGrant uint64, rate float64, retry time.Duration) uint64 {
	base := min(cacheMaxBatch, max(uint64(diffstore.PageSize), lastGrant*2))
	predicted := uint64(min(float64(cacheMaxLookahead), rate*max(cacheRetryWait, retry).Seconds()))
	return min(capacity-capacity/4, max(base, predicted))
}

func (c *elasticCacheController) updateWatermark(capacity uint64) uint64 {
	margin := cacheGrowthMargin(capacity, c.growth, c.rate.bytesPerSecond, c.retryWindow)
	// The notifier counts pages. Use the same page threshold for the decision.
	threshold := max(uint64(diffstore.PageSize), (capacity-margin)/diffstore.PageSize*diffstore.PageSize)
	if threshold != c.watermark {
		c.watermark = threshold
		c.cache.SetBudgetNotifier(c.wake, threshold)
	}
	return capacity - threshold
}

func (c *elasticCacheController) deferGrowth(wait time.Duration) {
	c.cache.CancelGrowthWait()
	c.retryWindow = wait
	c.growAfter = time.Now().Add(wait)
	if c.retryTimer == nil {
		c.retryTimer = time.NewTimer(wait)
	} else {
		c.retryTimer.Reset(wait)
	}
}

func (c *elasticCacheController) run() {
	ticker := time.NewTicker(cacheIdleTick)
	defer ticker.Stop()
	defer func() {
		if c.retryTimer != nil {
			c.retryTimer.Stop()
		}
	}()
	for {
		var retry <-chan time.Time
		if c.retryTimer != nil {
			retry = c.retryTimer.C
		}
		select {
		case <-c.ctx.Done():
			return
		case <-c.wake:
			c.adjust(false)
		case <-retry:
			c.adjust(false)
		case <-c.hooks.CacheWake():
			c.adjust(false)
		case <-ticker.C:
			c.adjust(true)
		}
	}
}

// adjust is the only controller worker: idle-threshold and node-directed
// requests both use the same bounded, asynchronous physical reclaim path.
func (c *elasticCacheController) adjust(tick bool) {
	if c.ctx.Err() != nil {
		return
	}
	s := c.cache.BudgetSnapshot()
	if tick {
		_ = c.cache.AgeClean(c.idleAfter)
		s = c.cache.BudgetSnapshot()
	}
	now := time.Now()
	c.rate.observe(now, s.Demand)
	minimum := min(s.Maximum, cacheBudgetUnit)
	if c.hooks.CacheCoordinated() {
		if c.adjustCoordinatedReclaim(s, tick) {
			return
		}
	} else {
		target, seq := c.hooks.CacheRequest()
		if target > 0 {
			var released uint64
			if (seq == 0 || seq != c.pendingAck) && s.Capacity > max(minimum, target) {
				released, _ = c.reclaimBudget(s.Capacity - max(minimum, target))
			}
			// A lost acknowledgement may be retried without evicting more pages.
			// StateSync can cancel this request or replace it with a new sequence.
			if released > 0 || seq != 0 {
				c.pendingAck = seq
				if c.reportReclaim(seq) == nil {
					c.pendingAck = 0
				}
			}
			return
		}
		c.pendingAck = 0

		// Observe unused grant headroom on maintenance ticks. A queued I/O wake
		// from before a grant must not immediately return the newly granted pages.
		if tick || c.moreIdleReclaim {
			c.moreIdleReclaim = false
			idle := s.Capacity - s.Used + s.Expired
			if s.Capacity > minimum && idle >= cacheBudgetUnit {
				wanted := min(s.Capacity-minimum, idle/cacheBudgetUnit*cacheBudgetUnit)
				if released, _ := c.reclaimBudget(wanted); released > 0 {
					_ = c.reportReclaim(0)
					if released == cacheMaxBatch && wanted > released {
						c.moreIdleReclaim = true
						c.notify()
					}
					return
				}
			}
		}
	}
	if s.Demand > c.lastDemand {
		c.pendingGrowth = true
	}
	if s.Capacity >= s.Maximum {
		c.pendingGrowth = false
		c.lastDemand = s.Demand
		return
	}
	margin := c.updateWatermark(s.Capacity)
	if !cacheHasGrowthDemand(s, margin) {
		c.pendingGrowth = false
		return
	}
	if !c.pendingGrowth || time.Now().Before(c.growAfter) {
		return
	}
	request := min(s.Maximum-s.Capacity, min(cacheMaxBatch, max(cacheBudgetUnit, c.growth*2)))
	delta, newBudget, _, cooldown, err := c.hooks.RequestCacheBudget(s.Capacity, request)
	if err != nil {
		c.deferGrowth(cacheRetryWait)
		return
	}
	if delta == 0 {
		c.deferGrowth(max(cacheRetryWait, cooldown))
		return
	}
	if newBudget != s.Capacity+delta {
		c.deferGrowth(cacheRetryWait)
		return
	}
	// Only a confirmed grant enters the physical growth path. On failure the
	// snapshot below reports the prefix that became locally usable.
	applied := newBudget
	if ok, _ := c.cache.ApplyGrantedGrowth(c.ctx, newBudget); !ok {
		applied = c.cache.BudgetSnapshot().Capacity
	}
	if applied < newBudget {
		if c.cache.Err() == nil && c.cache.BudgetSnapshot().Resident <= applied {
			_, _, _, _, _ = c.hooks.RequestCacheBudget(applied, 0)
			c.hooks.confirmCacheReclaimCurrent(applied)
		}
		c.growth = max(cachePhysicalBatch, applied-s.Capacity)
		c.deferGrowth(cacheRetryWait)
		c.updateWatermark(applied)
		return
	}
	c.hooks.confirmCacheReclaimCurrent(applied)
	c.lastDemand = s.Demand
	c.pendingGrowth = false
	c.growth = delta
	c.retryWindow = 0
	c.updateWatermark(applied)
}

func (c *elasticCacheController) notify() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func cacheHasGrowthDemand(s diffstore.BudgetSnapshot, margin uint64) bool {
	if s.Capacity == 0 {
		return false
	}
	active := s.Used - min(s.Used, s.Expired)
	threshold := s.Capacity - min(s.Capacity, margin)
	return active >= threshold
}

// reclaimBudget releases at most one bounded request per invocation. The caller
// may receive a partial return or no bytes even after Clean pages are evicted.
func (c *elasticCacheController) reclaimBudget(request uint64) (released, evictedCleanPages uint64) {
	s := c.cache.BudgetSnapshot()
	minimum := min(s.Maximum, cacheBudgetUnit)
	if s.Capacity <= minimum || request == 0 || c.ctx.Err() != nil {
		return 0, 0
	}
	size := min(request, min(cacheMaxBatch, s.Capacity-minimum))
	beforeDemand := s.Demand
	next := max(minimum, s.Capacity-size)
	applied := s.Capacity
	var reclaimedInBurst uint64
	for applied > next && c.ctx.Err() == nil {
		step := max(next, applied-cachePhysicalReclaimBatch)
		ok, evicted, err := c.cache.TryResizeCapacityWithEvictions(step)
		evictedCleanPages += evicted
		if err != nil || !ok {
			break
		}
		reclaimedInBurst += applied - step
		applied = step
		if reclaimedInBurst >= (1 << 20) {
			// The same gentle pacing applies to local and node-directed reclaim.
			time.Sleep(time.Millisecond)
			reclaimedInBurst = 0
		} else {
			runtime.Gosched()
		}
	}
	if applied < s.Capacity {
		c.growth = cacheBudgetUnit
		c.rate = cacheAdmissionRate{}
		c.retryWindow = 0
		c.updateWatermark(applied)
		c.lastDemand = beforeDemand
		c.pendingGrowth = false
	}
	return s.Capacity - applied, evictedCleanPages
}

// Physical pages are already returned when the node sees a lower baseline.
// Keep the last confirmed charge if the backing hit a fatal rollback error.
func (c *elasticCacheController) reportReclaim(seq uint64) error {
	s := c.cache.BudgetSnapshot()
	current := s.Capacity
	if s.Resident > current {
		current = c.hooks.CacheReservation()
	}
	_, _, _, _, err := c.hooks.requestCacheBudget(current, 0, seq)
	return err
}
