package diffstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync"
	"time"
)

const (
	DefaultCacheSize      = 32 << 20
	DefaultMaxDirtySize   = 0 // no independent dirty ceiling; capacity still bounds admission
	cleanAgeBatchPages    = 8192
	grantHandoffWait      = 2 * time.Millisecond
	maxWritebackPages     = (1 << 20) / cowBlockSize
	maxWritebackMutations = (4 << 20) / cowBlockSize
)

type cacheState uint8

const (
	cacheLoading cacheState = iota
	cacheConstructing
	cacheClean
	cacheDirty
	cacheWriteback
	cacheDiscarding
)

type cacheKey struct {
	cow   *Disk
	block int64
}
type cachePage struct {
	key                 cacheKey
	data                *[cowBlockSize]byte // nil for explicit Zero; Data owns a buffer
	state               cacheState
	chargedDirty, fresh bool
	zero                bool // a DISCARD mutation, independent of cache state
	planned             bool // dirty Data queued for a later transaction of this worker
	prev, next          *cachePage
	lastTouch           int64
	expired             bool
}

// Intrusive lists reuse page metadata across arbitrarily many overwrites.
type pageList struct{ first, last *cachePage }

func (q *pageList) push(p *cachePage) {
	p.prev, p.next = q.last, nil
	if q.last != nil {
		q.last.next = p
	} else {
		q.first = p
	}
	q.last = p
}
func (q *pageList) remove(p *cachePage) {
	if p.prev != nil {
		p.prev.next = p.next
	} else {
		q.first = p.next
	}
	if p.next != nil {
		p.next.prev = p.prev
	} else {
		q.last = p.prev
	}
	p.prev, p.next = nil, nil
}

// Queue links and flags are protected by Cache.mu. The worker owns its bounded
// batch workspace; its done channel closes only after that workspace is idle.
type cacheWorker struct {
	cow          *Disk
	dirty        pageList
	kick         chan struct{}
	done         chan struct{}
	urgent, stop bool // protected by Cache.mu
	paused       bool // frozen capture or successor awaiting whole-group ownership
}

// Cache owns one sandbox's plaintext pages and one writeback worker per disk.
// All active root/data diffs must share this handle. Close the Disks before it.
// Page payload and metadata are bounded by capacity. Writeback stages frozen
// pages directly in the backend's bounded DIO workspace.
type Cache struct {
	mu                            sync.Mutex
	resizeMu                      sync.Mutex
	capacity, maxDirty, dirtyUsed int
	maxCapacity, maxDirtyLimit    int
	maxDirtyPerDisk               int // zero means no independent owner ceiling
	pages                         map[cacheKey]*cachePage
	free                          []*cachePage          // metadata only; all data pointers are nil
	freeData                      []*[cowBlockSize]byte // cleared, exclusively owned payloads
	backing                       *elasticBacking
	budgetWake                    chan<- struct{}
	grantWait                     *time.Timer
	grantWaitUsed                 bool
	budgetThreshold               int
	applyingGrant                 bool          // confirmed elastic growth in progress, under mu
	clients                       map[*Disk]int // dirty reservations, including construction and I/O
	chargedZeros                  map[*Disk]int // charged Zero pages, including frozen I/O
	clean, expired                pageList
	started                       time.Time
	expiredPages                  int
	changed                       chan struct{}
	workers                       map[*Disk]*cacheWorker
	workersRunning                int
	done                          chan struct{}
	doneOnce                      sync.Once
	closed                        bool
	active                        map[*Disk]bool
	err                           error
	onFatal                       func(error)
	hooks                         cacheHooks
	writeBytes, writeBatches      uint64
	peakUsed, peakDirty           int
	policyDemandSeq               uint64
}

// BudgetSnapshot is constant-time and does not traverse cached pages. It is
// the input to the async cache capacity controller, never an RPC hot path.
type BudgetSnapshot struct {
	Capacity uint64
	Maximum  uint64
	Used     uint64
	Dirty    uint64
	Expired  uint64
	Resident uint64
	Demand   uint64
}

func (c *Cache) BudgetSnapshot() BudgetSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	result := BudgetSnapshot{
		Capacity: uint64(c.capacity) * cowBlockSize,
		Maximum:  uint64(c.maxCapacity) * cowBlockSize,
		Used:     uint64(len(c.pages)) * cowBlockSize,
		Dirty:    uint64(c.dirtyUsed) * cowBlockSize,
		Expired:  uint64(c.expiredPages) * cowBlockSize,
		Demand:   c.policyDemandSeq,
	}
	if c.backing != nil {
		result.Resident = uint64(c.backing.resident) * cowBlockSize
	}
	return result
}

// SetBudgetNotifier updates the growth threshold and wakes the worker if the
// new threshold has already been crossed.
func (c *Cache) SetBudgetNotifier(wake chan<- struct{}, threshold uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.budgetWake = wake
	c.budgetThreshold = int(threshold / cowBlockSize)
	if c.budgetThreshold <= 0 {
		c.budgetThreshold = 1
	}
	if len(c.pages) >= c.budgetThreshold && c.budgetWake != nil {
		select {
		case c.budgetWake <- struct{}{}:
		default:
		}
	}
}

// Hooks are installed before starting workers, only by deterministic tests.
type cacheHooks struct {
	idle           func() // observes the worker entering its event wait, under mu
	afterReadCopy  func()
	waiting        func()
	beforeSelect   func()
	newTimer       func() (<-chan time.Time, func())
	aggregating    func()
	beforeWrite    func([]*cachePage) error
	beforeGrowStep func()       // deterministic pause outside mu before preparing granted memory
	beforeCleanup  func() error // deterministic failure-path I/O gate for tests
}

// CacheOption configures an optional shared-cache policy at construction time.
type CacheOption interface {
	applyCache(*cacheOptions) error
}

type cacheOptions struct {
	maxDirtyPerDisk uint64
	perDiskSet      bool
}

type perDiskDirtyLimitOption struct{ size uint64 }

// WithPerDiskDirtyLimit bounds each writable Disk's dirty reservations,
// including pages being constructed, explicit Zero pages and in-flight
// writeback. Zero adds no independent per-disk limit. A positive value must be
// a 4 KiB multiple; the shared dirty budget and current cache capacity still
// apply, so this limit may exceed either without increasing their bounds.
func WithPerDiskDirtyLimit(size uint64) CacheOption {
	return perDiskDirtyLimitOption{size: size}
}

func (o perDiskDirtyLimitOption) applyCache(options *cacheOptions) error {
	if options.perDiskSet {
		return fmt.Errorf("diffstore: duplicate WithPerDiskDirtyLimit")
	}
	options.maxDirtyPerDisk, options.perDiskSet = o.size, true
	return nil
}

// NewCache creates a fixed-capacity cache. A zero maxDirtySize adds no
// independent dirty limit; the cache capacity always bounds dirty admission.
func NewCache(cacheSize, maxDirtySize uint64, options ...CacheOption) (*Cache, error) {
	return newCache(cacheSize, maxDirtySize, cacheHooks{}, options...)
}

func newCache(size, dirty uint64, hooks cacheHooks, options ...CacheOption) (*Cache, error) {
	var config cacheOptions
	for _, option := range options {
		if option == nil {
			return nil, fmt.Errorf("diffstore: nil CacheOption")
		}
		if err := option.applyCache(&config); err != nil {
			return nil, err
		}
	}
	return newCacheWithLimits(size, dirty, config.maxDirtyPerDisk, hooks)
}

func newCacheWithLimits(size, dirty, perDisk uint64, hooks cacheHooks) (*Cache, error) {
	if size == 0 || dirty > size || size%cowBlockSize != 0 || dirty%cowBlockSize != 0 || perDisk%cowBlockSize != 0 || size > uint64(int(^uint(0)>>1)) || perDisk > uint64(int(^uint(0)>>1)) {
		return nil, fmt.Errorf("diffstore: invalid COW cache or dirty limit")
	}
	c := &Cache{
		capacity:        int(size / cowBlockSize),
		maxCapacity:     int(size / cowBlockSize),
		maxDirtyLimit:   int(dirty / cowBlockSize),
		maxDirtyPerDisk: int(perDisk / cowBlockSize),
		pages:           make(map[cacheKey]*cachePage),
		clients:         make(map[*Disk]int),
		chargedZeros:    make(map[*Disk]int),
		workers:         make(map[*Disk]*cacheWorker),
		active:          make(map[*Disk]bool),
		done:            make(chan struct{}),
		started:         time.Now(),
		hooks:           hooks,
	}
	c.maxDirty = c.dirtyLimitAtCapacity(c.capacity)
	return c, nil
}

func (c *Cache) dirtyLimitAtCapacity(capacity int) int {
	if c.maxDirtyLimit == 0 {
		return capacity
	}
	return min(c.maxDirtyLimit, capacity)
}

func (c *Cache) dirtyFullLocked(cow *Disk) bool {
	return c.dirtyUsed >= c.maxDirty || c.maxDirtyPerDisk > 0 && c.clients[cow] >= c.maxDirtyPerDisk
}

func (c *Cache) markDoneLocked() {
	if c.workersRunning == 0 && (c.closed || c.err != nil) {
		c.doneOnce.Do(func() { close(c.done) })
	}
}

// NewElasticCache keeps the configured cache size as an absolute maximum while
// starting with a smaller effective capacity. The current capacity can then be
// adjusted without replacing the shared cache or its writeback workers. A zero
// maxDirtySize follows the current capacity without adding another limit.
func NewElasticCache(maxCacheSize, maxDirtySize, initialSize uint64, options ...CacheOption) (*Cache, error) {
	if err := safeElasticHostPageSize(os.Getpagesize()); err != nil {
		return nil, err
	}
	if initialSize == 0 || initialSize > maxCacheSize || initialSize%cowBlockSize != 0 {
		return nil, fmt.Errorf("diffstore: initial cache size must be a positive 4 KiB multiple <= maximum")
	}
	c, err := NewCache(maxCacheSize, maxDirtySize, options...)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.backing = &elasticBacking{}
	err = c.backing.prepare(int(initialSize / cowBlockSize))
	if err == nil {
		c.capacity = int(initialSize / cowBlockSize)
		c.maxDirty = c.dirtyLimitAtCapacity(c.capacity)
	}
	c.mu.Unlock()
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

// TryResizeCapacity changes the effective logical capacity. On shrink it
// evicts only clean pages and leaves in-flight or dirty pages untouched. A
// false result means the target could not be reached and the original capacity
// remains in force. Elastic caches also reclaim physical backing pages
// before reporting a successful shrink to the resource controller.
func (c *Cache) TryResizeCapacity(size uint64) (bool, error) {
	return c.resizeCapacity(context.Background(), size, false)
}

// ApplyGrantedGrowth installs an already authorized elastic grant in 1 MiB
// steps. On failure, BudgetSnapshot reports the installed prefix. Writers can
// wait for a local step before replacing active Clean pages.
func (c *Cache) ApplyGrantedGrowth(ctx context.Context, size uint64) (bool, error) {
	return c.resizeCapacity(ctx, size, true)
}

func (c *Cache) resizeCapacity(ctx context.Context, size uint64, granted bool) (bool, error) {
	if size == 0 || size%cowBlockSize != 0 || size/cowBlockSize > uint64(c.maxCapacity) {
		return false, fmt.Errorf("diffstore: effective cache size outside configured bounds")
	}
	target := int(size / cowBlockSize)
	// Serializes backing ownership and unmap without blocking foreground
	// cache accesses during an ordinary capacity grow.
	var report func(error)
	var fatal error
	c.resizeMu.Lock()
	defer func() {
		c.resizeMu.Unlock()
		if report != nil {
			report(fatal)
		}
	}()
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkLocked(ctx); err != nil {
		return false, err
	}
	if granted && (target < c.capacity || c.backing == nil) {
		return false, fmt.Errorf("diffstore: expected a grant for elastic cache growth")
	}
	if target == c.capacity {
		return true, nil
	}
	if target > c.capacity && c.backing != nil {
		step := target - c.capacity
		if granted {
			step = (1 << 20) / cowBlockSize
			c.applyingGrant = true
			c.stopGrantWaitLocked()
			defer func() {
				c.applyingGrant = false
				c.grantWaitUsed = c.capacity < target
				c.signalLocked()
			}()
		}
		for c.capacity < target {
			count := min(step, target-c.capacity)
			c.mu.Unlock()
			if c.hooks.beforeGrowStep != nil {
				c.hooks.beforeGrowStep()
			}
			prepared, err := c.backing.stagePrepare(count)
			c.mu.Lock()
			if err != nil {
				var rollback *cacheBackingRollbackFailure
				if errors.As(err, &rollback) {
					fatal = fmt.Errorf("diffstore: unrecoverable cache backing error: %w", err)
					report = c.failLocked(fatal)
				}
				return false, err
			}
			// Finish the prepared step before observing cancellation. If the
			// cache itself failed, discard uninstalled backing as usual.
			if err := c.checkLocked(context.Background()); err != nil {
				return false, errors.Join(err, prepared.abort())
			}
			c.backing.installPrepared(prepared)
			c.capacity += count
			c.maxDirty = c.dirtyLimitAtCapacity(c.capacity)
			c.signalLocked()
			if c.capacity < target {
				c.mu.Unlock()
				runtime.Gosched()
				c.mu.Lock()
				if err := c.checkLocked(ctx); err != nil {
					return false, err
				}
			}
		}
		return true, nil
	}
	if target < c.capacity {
		// Preflight so a blocked shrink does not discard any clean page.
		excess := len(c.pages) - target
		if excess > 0 {
			clean := 0
			for p := c.expired.first; p != nil && clean < excess; p = p.next {
				clean++
			}
			for p := c.clean.first; p != nil && clean < excess; p = p.next {
				clean++
			}
			if clean < excess {
				return false, nil
			}
			for len(c.pages) > target {
				victim := c.oldestCleanLocked()
				victim.key.cow.resizeEvictions++
				c.releaseLocked(victim)
			}
		}
	}
	if c.backing != nil {
		var err error
		if target > c.capacity {
			err = c.backing.prepare(target)
		} else {
			err = c.backing.reclaim(target)
		}
		if err != nil {
			// madvise and mmap can fail after some pages were returned or
			// faulted. Restore the old physical quota before letting I/O
			// use this cache again. If rollback itself fails, terminate
			// through the normal sticky cache failure path, never panic
			// on a missing payload or return a fictitious node grant.
			var rollbackErr error
			if c.backing.resident > c.capacity {
				rollbackErr = c.backing.reclaim(c.capacity)
			} else if c.backing.resident < c.capacity {
				rollbackErr = c.backing.prepare(c.capacity)
			}
			if rollbackErr != nil {
				fatal = fmt.Errorf("diffstore: cache physical resize failed: %w (rollback: %w)", err, rollbackErr)
				report = c.failLocked(fatal)
				return false, fatal
			}
			return false, err
		}
	}
	if target < c.capacity && len(c.free) > target {
		clear(c.free[target:])
		c.free = c.free[:target]
	}
	c.capacity = target
	c.maxDirty = c.dirtyLimitAtCapacity(target)
	c.signalLocked()
	return true, nil
}

type cacheDiskOption struct{ cache *Cache }

func WithCache(c *Cache) DiskOption { return cacheDiskOption{c} }
func (o cacheDiskOption) applyDisk(options *diskOptions) error {
	if o.cache == nil || options.cache != nil {
		return fmt.Errorf("diffstore: nil or duplicate WithCache")
	}
	options.cache = o.cache
	return nil
}
func (c *Cache) attach(cow *Disk) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	if c.closed {
		return os.ErrClosed
	}
	c.clients[cow] = 0
	w := &cacheWorker{paused: cow.following != nil, cow: cow, kick: make(chan struct{}, 1), done: make(chan struct{})}
	c.workers[cow] = w
	c.workersRunning++
	go c.run(w)
	return nil
}

// clean LRU is split into fresh and expired prefixes, retaining global LRU
// order without scanning expired entries on each age tick.
func (c *Cache) oldestCleanLocked() *cachePage {
	if c.expired.first != nil {
		return c.expired.first
	}
	return c.clean.first
}
func (c *Cache) removeCleanLocked(p *cachePage) {
	if p.expired {
		c.expired.remove(p)
		c.expiredPages--
		p.expired = false
	} else {
		c.clean.remove(p)
	}
}
func (c *Cache) touchCleanLocked(p *cachePage) {
	c.removeCleanLocked(p)
	c.pushCleanLocked(p)
}
func (c *Cache) pushCleanLocked(p *cachePage) {
	p.lastTouch = time.Since(c.started).Nanoseconds()
	p.expired = false
	c.clean.push(p)
}

// AgeClean counts Clean pages idle at one observation time. It does not evict
// them. A large observation releases the I/O lock between metadata batches.
func (c *Cache) AgeClean(olderThan time.Duration) uint64 {
	if olderThan <= 0 {
		return 0
	}
	cutoff := time.Since(c.started).Nanoseconds() - int64(olderThan)
	for {
		c.mu.Lock()
		for marked := 0; marked < cleanAgeBatchPages; marked++ {
			p := c.clean.first
			if p == nil || p.lastTouch > cutoff {
				idle := uint64(c.expiredPages) * cowBlockSize
				c.mu.Unlock()
				return idle
			}
			c.clean.remove(p)
			p.expired = true
			c.expired.push(p)
			c.expiredPages++
		}
		c.mu.Unlock()
		runtime.Gosched()
	}
}

// Allocate a broadcast generation only when someone actually waits. Hot page
// publication need not allocate a channel for a nonexistent waiter.
func (c *Cache) changeLocked() <-chan struct{} {
	if c.changed == nil {
		c.changed = make(chan struct{})
	}
	return c.changed
}
func (c *Cache) signalLocked() {
	if c.changed != nil {
		close(c.changed)
		c.changed = nil
	}
}
func (c *Cache) kickLocked(urgent bool) {
	for _, w := range c.workers {
		w.wakeLocked(urgent)
	}
}

func (w *cacheWorker) wakeLocked(urgent bool) {
	w.urgent = w.urgent || urgent
	select {
	case w.kick <- struct{}{}:
	default:
	}
}

func (c *Cache) kickOwnerLocked(cow *Disk, urgent bool) {
	if w := c.workers[cow]; w != nil {
		w.wakeLocked(urgent)
	}
}

// Shared pressure needs progress from every owner. Otherwise only this disk
// can release the reservation or in-flight page that its frontend awaits.
func (c *Cache) kickPressureLocked(cow *Disk) {
	if c.dirtyUsed >= c.maxDirty || len(c.pages) == c.capacity && c.oldestCleanLocked() == nil {
		c.kickLocked(true)
	} else {
		c.kickOwnerLocked(cow, true)
	}
}
func (c *Cache) checkLocked(ctx context.Context) error {
	if c.err != nil {
		return c.err
	}
	if c.closed {
		return os.ErrClosed
	}
	return ctx.Err()
}
func (c *Cache) waitLocked(ctx context.Context) error {
	ch := c.changeLocked()
	if c.hooks.waiting != nil {
		c.hooks.waiting()
	}
	c.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (c *Cache) reserveLocked(key cacheKey, dirty bool) *cachePage {
	if len(c.pages) == c.capacity {
		victim := c.oldestCleanLocked()
		if victim == nil {
			return nil
		}
		victim.key.cow.admissionEvictions++
		c.releaseLocked(victim)
	}
	var p *cachePage
	if n := len(c.free); n > 0 {
		p = c.free[n-1]
		c.free[n-1] = nil
		c.free = c.free[:n-1]
	} else {
		p = &cachePage{}
	}
	p.key, p.chargedDirty = key, dirty
	p.state = cacheLoading
	if dirty {
		p.state = cacheConstructing
		c.dirtyUsed++
		c.clients[key.cow]++
	}
	c.pages[key] = p
	c.policyDemandSeq++
	// Sample admissions below the watermark once per 4 MiB during growth.
	const samplePages = (4 << 20) / cowBlockSize
	if c.budgetWake != nil && (len(c.pages) >= c.budgetThreshold ||
		c.capacity < c.maxCapacity && c.policyDemandSeq%samplePages == 0) {
		select {
		case c.budgetWake <- struct{}{}:
		default:
		}
	}
	c.peakUsed = max(c.peakUsed, len(c.pages))
	c.peakDirty = max(c.peakDirty, c.dirtyUsed)
	return p
}

// Payloads are separate from page metadata so accepting Zero never has to
// allocate a 4 KiB array. Both pools are bounded by the existing page capacity:
// a new payload is needed only when an admitted page lacks one and this pool is
// empty. Every buffer returned by this helper is zeroed, including reuse after
// Data became Zero. The caller holds mu and owns the page's mutable state.
func (c *Cache) acquireDataLocked(p *cachePage) {
	if p.data != nil {
		return
	}
	if c.backing != nil {
		p.data = c.backing.take()
		return
	}
	if n := len(c.freeData); n > 0 {
		p.data = c.freeData[n-1]
		c.freeData[n-1] = nil
		c.freeData = c.freeData[:n-1]
	} else {
		p.data = &[cowBlockSize]byte{}
	}
}

// A frozen page cannot reach here until its I/O has finished. Clear the old
// plaintext before retaining its buffer for a later Data page; Zero metadata
// itself has no payload to clear or retain.
func (c *Cache) releaseDataLocked(p *cachePage) {
	if p.data != nil {
		if c.backing != nil {
			c.backing.put(p.data)
		} else {
			clear(p.data[:])
			c.freeData = append(c.freeData, p.data)
		}
		p.data = nil
	}
}

func (c *Cache) releaseLocked(p *cachePage) {
	switch p.state {
	case cacheClean:
		c.removeCleanLocked(p)
	case cacheDirty:
		c.workers[p.key.cow].dirty.remove(p)
	}
	delete(c.pages, p.key)
	if p.chargedDirty {
		if p.zero {
			c.chargedZeros[p.key.cow]--
		}
		c.dirtyUsed--
		c.clients[p.key.cow]--
	}
	c.releaseDataLocked(p)
	p.key = cacheKey{}
	p.planned = false
	p.chargedDirty = false
	p.fresh = false
	p.zero = false
	p.prev = nil
	p.next = nil
	p.lastTouch = 0
	p.expired = false
	c.free = append(c.free, p)
}

// read is called with every foreground stripe for this upper-only range held.
// Hits copy under mu; cold full-page runs reserve bounded Loading entries, then
// use the existing DIO workspace outside mu. Stripes prevent writes/discard even
// when a full cache requires bypass; Loading entries cannot be evicted.
func (c *Cache) read(ctx context.Context, cow *Disk, buf []byte, offset int64) (int, error) {
	done := 0
	for done < len(buf) {
		pos := offset + int64(done)
		key := cacheKey{cow, pos / cowBlockSize}
		length := min(len(buf)-done, cowBlockSize-int(pos%cowBlockSize))
		c.mu.Lock()
		if err := c.checkLocked(ctx); err != nil {
			c.mu.Unlock()
			return done, err
		}
		if p := c.pages[key]; p != nil {
			if p.state == cacheLoading || p.state == cacheConstructing || p.state == cacheDiscarding {
				if err := c.waitLocked(ctx); err != nil {
					return done, err
				}
				continue
			}
			if p.zero {
				clear(buf[done : done+length])
			} else {
				copy(buf[done:done+length], p.data[pos%cowBlockSize:])
			}
			if p.state == cacheClean {
				c.touchCleanLocked(p)
			}
			c.mu.Unlock()
			done += length
			continue
		}
		if pos%cowBlockSize == 0 && length == cowBlockSize {
			n, err := c.readColdRunLocked(ctx, cow, buf[done:], pos)
			done += n
			if err != nil {
				return done, err
			}
			continue
		}
		// Partial edges retain full-page loading without allocating a request buffer.
		cow.upperReadMissPages++
		p := c.reserveLocked(key, false)
		if p != nil {
			c.acquireDataLocked(p)
		}
		c.mu.Unlock()
		if p == nil {
			n, err := readBackendAt(ctx, cow.diff, buf[done:done+length], pos)
			done += n
			if err != nil {
				return done, err
			}
			continue
		}
		err := readBackendFullAt(ctx, cow.diff, p.data[:], key.block*cowBlockSize)
		c.mu.Lock()
		if err == nil {
			err = c.checkLocked(ctx)
		}
		if err != nil {
			c.releaseLocked(p)
		} else {
			p.state = cacheClean
			c.pushCleanLocked(p)
			copy(buf[done:done+length], p.data[pos%cowBlockSize:])
		}
		c.signalLocked()
		c.mu.Unlock()
		if err != nil {
			return done, err
		}
		done += length
	}
	return done, nil
}

// Starts at a missing aligned page, with mu held; returns with it unlocked.
// Only the requested cold run is read. No dirty, writeback, loading, clean hit,
// base page or hole is included. The fixed pointer array adds no payload buffer.
func (c *Cache) readColdRunLocked(ctx context.Context, cow *Disk, buf []byte, offset int64) (int, error) {
	var reserved [maxDiffScratchSize / cowBlockSize]*cachePage
	count := 0
	for count < min(len(reserved), len(buf)/cowBlockSize) {
		key := cacheKey{cow, offset/cowBlockSize + int64(count)}
		if c.pages[key] != nil {
			break
		}
		reserved[count] = c.reserveLocked(key, false)
		if reserved[count] != nil {
			c.acquireDataLocked(reserved[count])
		}
		count++
	}
	cow.upperReadMissPages += uint64(count)
	c.mu.Unlock()
	length := count * cowBlockSize
	err := withBackendDirectRead(ctx, cow.diff, length, offset, func(plain []byte) error {
		// Loading entries are privately owned until publication: eviction,
		// writes and discard cannot release or change them, and the COW's
		// operation lifetime prevents detach. Fill from owned plaintext before
		// taking the global lock to publish the completed pages.
		for i, p := range reserved[:count] {
			if p != nil {
				copy(p.data[:], plain[i*cowBlockSize:(i+1)*cowBlockSize])
			}
		}
		c.mu.Lock()
		if err := c.checkLocked(ctx); err != nil {
			c.mu.Unlock()
			return err
		}
		for _, p := range reserved[:count] {
			if p == nil {
				continue
			}
			p.state = cacheClean
			c.pushCleanLocked(p)
		}
		c.signalLocked()
		c.mu.Unlock()
		// Publish from private plaintext before exposing any bytes to the caller.
		copy(buf[:length], plain)
		if c.hooks.afterReadCopy != nil {
			c.hooks.afterReadCopy()
		}
		return nil
	})
	if err != nil {
		c.mu.Lock()
		for _, p := range reserved[:count] {
			if p != nil {
				c.releaseLocked(p)
			}
		}
		c.signalLocked()
		c.mu.Unlock()
		return 0, err
	}
	return length, nil
}

// A foreground writer drops its block stripe before sleeping. The wake channel
// is captured under mu to avoid lost wakeups; every retry reacquires the stripe
// and reevaluates upper presence, cache state and all applicable quotas.
type cacheRetry struct{ wake <-chan struct{} }

func (*cacheRetry) Error() string { return "diffstore: retry cache admission" }
func (c *Cache) retryLocked() error {
	retry := &cacheRetry{c.changeLocked()}
	if c.hooks.waiting != nil {
		c.hooks.waiting()
	}
	c.mu.Unlock()
	return retry
}

// A full writer can arrive just before the budget worker starts installing
// its next grant. Share one bounded handoff wait across all writers. If it
// expires, replacement proceeds until another grant is physically installed.
func (c *Cache) waitForGrowthLocked() bool {
	if c.applyingGrant || c.grantWait != nil {
		return true
	}
	if c.grantWaitUsed || c.backing == nil || c.budgetWake == nil || c.capacity >= c.maxCapacity {
		return false
	}
	c.grantWaitUsed = true
	select {
	case c.budgetWake <- struct{}{}:
	default:
	}
	var timer *time.Timer
	timer = time.AfterFunc(grantHandoffWait, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.grantWait == timer {
			c.grantWait = nil
			c.signalLocked()
		}
	})
	c.grantWait = timer
	return true
}

func (c *Cache) stopGrantWaitLocked() {
	if c.grantWait != nil {
		c.grantWait.Stop()
		c.grantWait = nil
		c.signalLocked()
	}
}

// CancelGrowthWait resumes ordinary full-cache replacement after a denied or
// failed budget request, until a subsequent grant is installed.
func (c *Cache) CancelGrowthWait() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.grantWaitUsed = true
	c.stopGrantWaitLocked()
}

// write reserves capacity and both dirty budgets atomically. Initialization fills the reserved
// page directly, so a waiting guest never owns an extra queued payload copy.
func (c *Cache) write(ctx context.Context, cow *Disk, buf []byte, offset, block int64, upper bool, init func([]byte) error) (int, error) {
	key := cacheKey{cow, block}
	c.mu.Lock()
	if err := c.checkLocked(ctx); err != nil {
		c.mu.Unlock()
		return 0, err
	}
	p := c.pages[key]
	if p != nil && p.state != cacheClean && p.state != cacheDirty {
		c.kickOwnerLocked(cow, true)
		return 0, c.retryLocked()
	}
	if p != nil && p.state == cacheDirty {
		if p.zero {
			c.chargedZeros[cow]--
			// A partial write must preserve logical zero outside its range,
			// never stale bytes from the backend or a recycled Data buffer.
			c.acquireDataLocked(p)
		}
		p.zero = false
		copy(p.data[offset%cowBlockSize:], buf)
		c.mu.Unlock()
		return len(buf), nil
	}
	if c.dirtyFullLocked(cow) {
		c.kickPressureLocked(cow)
		return 0, c.retryLocked()
	}
	if p != nil {
		c.removeCleanLocked(p)
		p.state = cacheDirty
		p.chargedDirty = true
		c.dirtyUsed++
		c.clients[cow]++
		c.peakDirty = max(c.peakDirty, c.dirtyUsed)
		p.zero = false
		copy(p.data[offset%cowBlockSize:], buf)
		c.workers[cow].dirty.push(p)
		c.kickOwnerLocked(cow, false)
		c.mu.Unlock()
		return len(buf), nil
	}
	// Preserve active Clean pages through a grant handoff or a local grow.
	// The retry path drops the stripe. Expired slots are reusable immediately.
	if len(c.pages) == c.capacity && c.expired.first == nil && c.clean.first != nil && c.waitForGrowthLocked() {
		return 0, c.retryLocked()
	}
	p = c.reserveLocked(key, true)
	if p == nil {
		c.kickPressureLocked(cow)
		return 0, c.retryLocked()
	}
	c.acquireDataLocked(p)
	p.fresh = !upper
	c.mu.Unlock()
	err := init(p.data[:])
	c.mu.Lock()
	if err == nil {
		err = c.checkLocked(ctx)
	}
	if err != nil {
		c.releaseLocked(p)
		c.signalLocked()
		c.mu.Unlock()
		return 0, err
	}
	copy(p.data[offset%cowBlockSize:], buf)
	p.zero = false
	p.state = cacheDirty
	c.workers[cow].dirty.push(p)
	// Cache content and upper presence become visible before worker selection
	// and before the frontend drops the same-block stripe.
	cow.markDirty(block)
	c.signalLocked()
	c.kickOwnerLocked(cow, false)
	c.mu.Unlock()
	return len(buf), nil
}

// stageZero accepts one explicit v4 DISCARD page under its foreground stripe.
// Zero shares the ordinary cache and dirty budgets. If either quota blocks a
// cold/clean page and no same-owner Zero can release quota, use the synchronous
// single-page path instead of preventing a reclaiming discard from entering.
// Other admission waits drop the stripe exactly like WriteAt. A selected writeback
// remains immutable until completion, so an older Data write cannot resurrect
// after Zero is accepted. Zero has no payload; reads synthesize zeros, and a
// later Data write acquires a zeroed buffer without consulting the old backend,
// template or base. The original logical total/dirty charges remain unchanged.
func (c *Cache) stageZero(ctx context.Context, cow *Disk, block int64) error {
	c.mu.Lock()
	if err := c.checkLocked(ctx); err != nil {
		c.mu.Unlock()
		return err
	}
	p := c.pages[cacheKey{cow, block}]
	if p != nil && p.state != cacheClean && p.state != cacheDirty {
		c.kickOwnerLocked(cow, true)
		return c.retryLocked()
	}
	alreadyDirty := p != nil && p.state == cacheDirty
	if !alreadyDirty {
		blockedTotal := p == nil && len(c.pages) == c.capacity && c.oldestCleanLocked() == nil
		if c.dirtyFullLocked(cow) || blockedTotal {
			if c.chargedZeros[cow] == 0 && !cow.ownershipPending() {
				// Still holding the foreground stripe. Do not kick a queued
				// Data allocation before this space-releasing mutation; the
				// old synchronous path rechecks page state and owns completion.
				c.mu.Unlock()
				return c.discard(ctx, cow, block, block)
			}
			c.kickPressureLocked(cow)
			return c.retryLocked()
		}
		if p == nil {
			p = c.reserveLocked(cacheKey{cow, block}, true)
			if p == nil {
				c.kickPressureLocked(cow)
				return c.retryLocked()
			}
		} else {
			c.removeCleanLocked(p)
			p.chargedDirty = true
			c.dirtyUsed++
			c.clients[cow]++
			c.peakDirty = max(c.peakDirty, c.dirtyUsed)
		}
	}
	c.releaseDataLocked(p)
	if !p.zero {
		c.chargedZeros[cow]++
	}
	// A discarded candidate forfeits its turn in the current Data plan.
	// Start the replacement at the tail so repeated kind changes at the
	// oldest block cannot keep reselecting its neighbours ahead of other work.
	if p.planned {
		c.workers[cow].dirty.remove(p)
		p.planned = false
		alreadyDirty = false
	}
	p.zero, p.fresh, p.state = true, false, cacheDirty
	if !alreadyDirty {
		c.workers[cow].dirty.push(p)
	}
	// Logical ownership and readable Zero precede both worker selection and ACK.
	cow.markDirty(block)
	c.signalLocked()
	c.kickOwnerLocked(cow, false)
	c.mu.Unlock()
	return nil
}

func (c *Cache) run(w *cacheWorker) {
	defer func() {
		c.mu.Lock()
		c.workersRunning--
		close(w.done)
		c.markDoneLocked()
		c.signalLocked()
		c.mu.Unlock()
	}()
	batch := make([]*cachePage, 0, maxWritebackMutations)
	var records [maxWritebackMutations]pageWrite
	var order [maxWritebackPages]int64
	var pending []int64
	aggregated := false
	for {
		c.mu.Lock()
		if c.err != nil || c.closed || w.stop {
			c.mu.Unlock()
			return
		}
		if w.paused || c.oldestEligibleLocked(w) == nil {
			if d := w.cow.versions; d != nil {
				d.readOverlap.Store(false)
			}
			aggregated = false
			if c.hooks.idle != nil {
				c.hooks.idle()
			}
			c.mu.Unlock()
			<-w.kick
			continue
		}
		wait := !aggregated && !w.urgent
		c.mu.Unlock()
		if wait {
			c.aggregate(w)
		}
		// A burst gets one fixed window. Drain an existing backlog immediately,
		// including noncontiguous singletons, instead of sleeping per batch.
		aggregated = true
		if c.hooks.beforeSelect != nil {
			c.hooks.beforeSelect()
		}
		c.mu.Lock()
		if c.err != nil || c.closed || w.stop {
			c.mu.Unlock()
			return
		}
		if w.paused {
			c.mu.Unlock()
			continue
		}
		w.urgent = false
		batch = batch[:0]
		if anchor := c.oldestEligibleLocked(w); anchor != nil {
			// Finish the finite plan before considering newly dirtied pages.
			// Only block numbers survive I/O. A discard or release invalidates
			// the marker even if the same key is reused before we get here.
			freeze := w.cow.diff.policy().writebackDataPages
			// Limit the next Data freeze only when a same-disk backend
			// read overlapped writeback and the shared cache is full.
			// Use the current capacity under c.mu, including after a resize.
			d := w.cow.versions
			overlap := d != nil && d.readOverlap.Load()
			if overlap && len(c.pages) == c.capacity {
				freeze /= 2
			}
			for len(pending) > 0 && len(batch) < freeze {
				block := pending[0]
				pending = pending[1:]
				p := c.pages[cacheKey{w.cow, block}]
				if p == nil || !p.planned {
					continue
				}
				p.planned = false
				if p.state == cacheDirty && !p.zero {
					w.dirty.remove(p)
					p.state = cacheWriteback
					batch = append(batch, p)
				}
			}
			if len(batch) == 0 {
				batch, pending = c.selectWritebackLocked(w, anchor, batch, order[:0], freeze)
			}
			// DISCARD may have invalidated every pending block. Only
			// consume the hint on Data, even if there was room to spare.
			if overlap && len(batch) != 0 && !batch[0].zero {
				d.readOverlap.Store(false)
			}
		}
		if len(batch) == 0 {
			c.mu.Unlock()
			continue
		}
		cow := batch[0].key.cow
		off := batch[0].key.block * cowBlockSize
		c.active[cow] = true
		c.signalLocked()
		c.mu.Unlock()
		// Frozen pages remain readable; no writer may change or release them.
		for i, p := range batch {
			records[i] = pageWrite{Block: uint64(p.key.block), Fresh: p.fresh, Zero: p.zero}
			if !p.zero {
				records[i].Data = p.data[:]
			}
		}
		pages := records[:len(batch)]
		err := c.writeFrozen(cow, batch, pages)
		if !batch[0].zero && isWritebackSpacePressure(cow, err) {
			// The backend has joined/rolled back the failed reservation and
			// remains healthy. Keep this Data batch frozen while completing
			// one finite cohort of already accepted same-owner Zero mutations.
			if err = c.repairSpacePressure(cow); err == nil {
				// Retry only this immutable transaction. Earlier pages may
				// already have new writes. A second pressure failure is fatal.
				err = c.writeFrozen(cow, batch, pages)
			}
		}
		if err != nil {
			// A known failure must be visible before any potentially blocking
			// rollback. Keep active and the frozen pages until that I/O ends.
			c.mu.Lock()
			report := c.failLocked(fmt.Errorf("diffstore: diff writeback %s at %d: %w", cow.diff.name(), off, err))
			fatal := c.err
			c.mu.Unlock()
			if report != nil {
				report(fatal)
			}
		}
		var cleanupErr error
		if err != nil {
			if c.hooks.beforeCleanup != nil {
				cleanupErr = c.hooks.beforeCleanup()
			}
			// Only genuinely new upper blocks can be punched after a partial batch.
			// Existing upper blocks may already be partially changed; never hole them.
			if cleanupErr == nil {
				cleanupErr = cow.diff.cleanupWriteFailure(pages)
			}
		}
		c.mu.Lock()
		delete(c.active, cow)
		c.writeBatches++
		if err == nil && c.err == nil {
			c.completeWritebackLocked(batch)
		}
		if cleanupErr != nil {
			c.err = errors.Join(c.err, fmt.Errorf("diffstore: diff cleanup %s at %d: %w", cow.diff.name(), off, cleanupErr))
		}
		c.signalLocked()
		c.mu.Unlock()
		clear(pages)
		clear(batch)
	}
}

func (c *Cache) selectWritebackLocked(w *cacheWorker, anchor *cachePage, batch []*cachePage, pending []int64, freeze int) ([]*cachePage, []int64) {
	// Keep the oldest anchor, then fill its same-DIFF, same-kind batch
	// with neighboring runs before unrelated logical pages. The
	// bounded candidate list preserves batching for dispersed
	// writes while retaining physical coalescing for mapped pages.
	var candidates [maxWritebackMutations]*cachePage
	count := 0
	limit := maxWritebackPages
	if anchor.zero {
		limit = maxWritebackMutations
		freeze = limit
	}
	for p := anchor; p != nil && count < limit; p = p.next {
		if p.zero == anchor.zero {
			candidates[count] = p
			count++
		}
	}
	// Preserve the full selection order for physical allocation. Only
	// the first transaction leaves the dirty queue and lends buffers.
	for _, candidate := range candidates[:count] {
		if len(batch)+len(pending) == limit {
			break
		}
		if candidate.state != cacheDirty || candidate.planned {
			continue
		}
		first := candidate
		for n := 1; n < limit-len(batch)-len(pending) && first.key.block > 0; n++ {
			p := c.pages[cacheKey{anchor.key.cow, first.key.block - 1}]
			if p == nil || p.state != cacheDirty || p.zero != anchor.zero || p.planned {
				break
			}
			first = p
		}
		for block := first.key.block; len(batch)+len(pending) < limit; block++ {
			p := c.pages[cacheKey{anchor.key.cow, block}]
			if p == nil || p.state != cacheDirty || p.zero != anchor.zero || p.planned {
				break
			}
			if len(batch) == freeze {
				p.planned = true
				pending = append(pending, block)
				continue
			}
			w.dirty.remove(p)
			p.state = cacheWriteback
			batch = append(batch, p)
		}
	}
	return batch, pending
}

func (c *Cache) writeFrozen(cow *Disk, batch []*cachePage, pages []pageWrite) error {
	if err := c.Err(); err != nil {
		return err
	}
	if c.hooks.beforeWrite != nil {
		if err := c.hooks.beforeWrite(batch); err != nil {
			return err
		}
		// A foreground failure may have occurred while the gate was held.
		if err := c.Err(); err != nil {
			return err
		}
	}
	if d := cow.versions; d != nil && !pages[0].Zero {
		d.writingData.Store(true)
		defer d.writingData.Store(false)
	}
	return cow.diff.writePages(context.Background(), pages)
}

func (c *Cache) completeWritebackLocked(batch []*cachePage) {
	for _, p := range batch {
		if p.zero {
			// Committed Zero is readable from the backend. Return its quota
			// and metadata instead of crowding out Data on the clean LRU.
			c.releaseLocked(p)
			continue
		}
		c.writeBytes += cowBlockSize
		p.state = cacheClean
		p.fresh = false
		p.chargedDirty = false
		c.dirtyUsed--
		c.clients[p.key.cow]--
		c.pushCleanLocked(p)
	}
}

// Called only after v4 safely defers a reservation failure. Capture exactly the
// current same-owner dirty Zero pages; new arrivals cannot extend this repair or
// starve the frozen Data retry. The pointer cohort is bounded by dirty quota and
// borrows existing cache metadata. active remains the original owner throughout.
func (c *Cache) repairSpacePressure(cow *Disk) error {
	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		return err
	}
	count := 0
	dirty := &c.workers[cow].dirty
	for p := dirty.first; p != nil; p = p.next {
		if p.zero {
			count++
		}
	}
	cohort := make([]*cachePage, 0, count)
	for p := dirty.first; p != nil; {
		next := p.next
		if p.zero {
			dirty.remove(p)
			p.state = cacheWriteback
			cohort = append(cohort, p)
		}
		p = next
	}
	c.signalLocked()
	c.mu.Unlock()
	defer clear(cohort)
	var records [maxWritebackMutations]pageWrite
	for start := 0; start < len(cohort); start += maxWritebackMutations {
		batch := cohort[start:min(start+maxWritebackMutations, len(cohort))]
		for i, p := range batch {
			records[i] = pageWrite{Block: uint64(p.key.block), Zero: true}
		}
		pages := records[:len(batch)]
		err := c.writeFrozen(cow, batch, pages)
		clear(pages)
		c.mu.Lock()
		c.writeBatches++
		if err == nil && c.err == nil {
			c.completeWritebackLocked(batch)
		} else if err == nil {
			err = c.err
		}
		c.signalLocked()
		c.mu.Unlock()
		if err != nil {
			// Uncompleted cohort pages stay frozen/charged until the normal
			// fatal shutdown joins this worker and detaches the disk.
			return err
		}
	}
	return nil
}

// Pending owners remain dirty and rewritable. Their own queue is dormant until
// initialization completes; another disk never scans or waits on that prefix.
func (c *Cache) oldestEligibleLocked(w *cacheWorker) *cachePage {
	if w.dirty.first != nil && backendWritable(w.cow.diff) {
		return w.dirty.first
	}
	return nil
}

// Ordinary kicks do not shorten or restart the aggregation deadline. Pressure,
// Drain, failure and Close interrupt it. Tests supply a manually fired timer.
func (c *Cache) aggregate(w *cacheWorker) {
	var deadline <-chan time.Time
	var stop func()
	if c.hooks.newTimer != nil {
		deadline, stop = c.hooks.newTimer()
	} else {
		timer := time.NewTimer(time.Millisecond)
		deadline, stop = timer.C, func() { timer.Stop() }
	}
	defer stop()
	for {
		c.mu.Lock()
		urgent := w.urgent || w.stop || c.err != nil || c.closed
		c.mu.Unlock()
		if urgent {
			return
		}
		if c.hooks.aggregating != nil {
			c.hooks.aggregating()
		}
		select {
		case <-deadline:
			return
		case <-w.kick:
		}
	}
}

func (c *Cache) failLocked(err error) func(error) {
	if c.err != nil {
		return nil
	}
	c.err = err
	c.signalLocked()
	c.kickLocked(true)
	c.markDoneLocked()
	return c.onFatal
}

// SetFatalHandler installs the runtime's non-blocking termination reporter.
// It must not synchronously join the cache worker. A prior failure is replayed.
func (c *Cache) SetFatalHandler(report func(error)) {
	c.mu.Lock()
	c.onFatal = report
	err := c.err
	c.mu.Unlock()
	if err != nil && report != nil {
		report(err)
	}
}
func (c *Cache) Err() error { c.mu.Lock(); defer c.mu.Unlock(); return c.err }

// Drain waits for accepted dirty reservations and writeback without fsync.
// Callers stop frontend writes first when they need a stable boundary.
func (c *Cache) Drain(ctx context.Context) error { return c.drain(ctx, nil) }
func (c *Cache) drain(ctx context.Context, cow *Disk) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		c.mu.Lock()
		if c.err != nil {
			err := c.err
			c.mu.Unlock()
			return err
		}
		n := c.dirtyUsed
		if cow != nil {
			n = c.clients[cow]
		}
		if n == 0 {
			c.mu.Unlock()
			return nil
		}
		if cow == nil {
			c.kickLocked(true)
		} else {
			c.kickOwnerLocked(cow, true)
		}
		if err := c.waitLocked(ctx); err != nil {
			return err
		}
	}
}
func (c *Cache) detach(cow *Disk) {
	c.mu.Lock()
	w := c.workers[cow]
	if w != nil {
		w.stop = true
		w.wakeLocked(true)
	}
	// Even after fatal, only this disk's worker may still own its buffers.
	for c.active[cow] {
		_ = c.waitLocked(context.Background())
		c.mu.Lock()
	}
	c.mu.Unlock()
	if w != nil {
		<-w.done
	}
	c.mu.Lock()
	for key, p := range c.pages {
		if key.cow == cow {
			c.releaseLocked(p)
		}
	}
	delete(c.workers, cow)
	delete(c.clients, cow)
	delete(c.chargedZeros, cow)
	c.signalLocked()
	c.mu.Unlock()
}
func (c *Cache) Close() error {
	c.resizeMu.Lock()
	defer c.resizeMu.Unlock()
	c.mu.Lock()
	if len(c.clients) != 0 {
		c.mu.Unlock()
		return fmt.Errorf("diffstore: close COWs before their shared cache")
	}
	c.closed = true
	c.signalLocked()
	c.kickLocked(true)
	c.markDoneLocked()
	c.mu.Unlock()
	<-c.done
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, data := range c.freeData {
		clear(data[:])
	}
	c.freeData = nil
	c.free = nil
	if c.backing != nil {
		if err := c.backing.close(); err != nil && c.err == nil {
			c.err = err
		}
		c.backing = nil
	}
	return c.err
}

func (c *Cache) discard(ctx context.Context, cow *Disk, first, last int64) error {
	for {
		c.mu.Lock()
		if err := c.checkLocked(ctx); err != nil {
			c.mu.Unlock()
			return err
		}
		var pages [maxDiscardPages]*cachePage
		count, waiting := 0, false
		for block := first; block <= last; block++ {
			p := c.pages[cacheKey{cow, block}]
			if p == nil {
				continue // no reservation for an uncached page
			}
			if p.state != cacheClean && p.state != cacheDirty {
				waiting = true
				break
			}
			pages[count] = p
			count++
		}
		if waiting {
			if err := c.waitLocked(ctx); err != nil {
				return err
			}
			continue
		}
		// Freeze only after checking the entire batch under this same lock.
		// Waiting with a partially frozen batch could prevent writeback progress.
		for _, p := range pages[:count] {
			if p.state == cacheClean {
				c.removeCleanLocked(p)
			} else {
				c.workers[cow].dirty.remove(p)
			}
			p.state = cacheDiscarding
		}
		c.mu.Unlock()
		// Once frozen, completion cannot be abandoned on cancellation: publish
		// the complete batch, or the existing sticky failure, and wake waiters.
		err := cow.diff.discard(context.WithoutCancel(ctx), first*cowBlockSize, (last-first+1)*cowBlockSize)
		c.mu.Lock()
		var report func(error)
		if err == nil {
			for _, p := range pages[:count] {
				c.releaseLocked(p)
			}
			for block := first; block <= last; block++ {
				cow.markDirty(block)
			}
		} else {
			report = c.failLocked(fmt.Errorf("diffstore: discard blocks %d..%d: %w", first, last, err))
			for _, p := range pages[:count] {
				c.releaseLocked(p)
			}
		}
		fatal := c.err
		c.signalLocked()
		c.mu.Unlock()
		if report != nil {
			report(fatal)
		}
		return err
	}
}

// CacheStats reports shared sandbox totals in bytes, not per-disk budgets.
// Occupancy is charged in logical 4 KiB pages, including payload-free Zero;
// these fields do not measure heap allocation or retained buffer-pool memory.
type CacheStats struct {
	Used, DirtyUsed, Clean, Loading, Writeback uint64
	Capacity, MaxDirty, PeakUsed, PeakDirty    uint64
	WrittenBytes, WriteBatches                 uint64
	// ElasticCache payload: backing pages charged to this process's cgroup.
	ResidentPayload, ExpiredClean uint64
}

func (c *Cache) Stats() CacheStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := CacheStats{Used: uint64(len(c.pages)) * cowBlockSize, DirtyUsed: uint64(c.dirtyUsed) * cowBlockSize, Capacity: uint64(c.capacity) * cowBlockSize, MaxDirty: uint64(c.maxDirty) * cowBlockSize, PeakUsed: uint64(c.peakUsed) * cowBlockSize, PeakDirty: uint64(c.peakDirty) * cowBlockSize, WrittenBytes: c.writeBytes, WriteBatches: c.writeBatches}
	if c.backing != nil {
		s.ResidentPayload = uint64(c.backing.resident) * cowBlockSize
	}
	s.ExpiredClean = uint64(c.expiredPages) * cowBlockSize
	for _, p := range c.pages {
		switch p.state {
		case cacheClean:
			s.Clean += cowBlockSize
		case cacheLoading, cacheConstructing:
			s.Loading += cowBlockSize
		case cacheWriteback:
			s.Writeback += cowBlockSize
		}
	}
	return s
}

var _ io.Closer = (*Cache)(nil)
