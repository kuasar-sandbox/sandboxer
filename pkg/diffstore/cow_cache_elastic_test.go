package diffstore

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Kernel mincore confirms the test process holds real resident physical pages.
// Logical quota alone would not pass this check.
func mappedResidentPages(t *testing.T, m []byte) int {
	t.Helper()
	if len(m) == 0 {
		return 0
	}
	vec := make([]byte, (len(m)+4095)/4096)
	_, _, errno := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&m[0])), uintptr(len(m)), uintptr(unsafe.Pointer(&vec[0])))
	if errno != 0 {
		t.Fatalf("mincore: %v", errno)
	}
	n := 0
	for _, v := range vec {
		if v&1 != 0 {
			n++
		}
	}
	return n
}

func TestCOWCacheElasticPhysicalReturn(t *testing.T) {
	const mib = 1 << 20
	cache, err := NewElasticCache(16*mib, 8*mib, 8*mib)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	cache.mu.Lock()
	first := cache.backing.mappings[0]
	initial := mappedResidentPages(t, first)
	cache.mu.Unlock()
	if initial != len(first)/4096 {
		t.Fatalf("first segment not physically charged: %d", initial)
	}
	if ok, err := cache.TryResizeCapacity(16 * mib); err != nil || !ok {
		t.Fatalf("grow %v %v", ok, err)
	}
	cache.mu.Lock()
	var grown int
	for _, m := range cache.backing.mappings {
		grown += mappedResidentPages(t, m)
	}
	cache.mu.Unlock()
	if grown != 16*mib/4096 {
		t.Fatalf("actual charged pages after growth: %d", grown)
	}
	if ok, err := cache.TryResizeCapacity(8 * mib); err != nil || !ok {
		t.Fatalf("shrink %v %v", ok, err)
	}
	cache.mu.Lock()
	var shrunk int
	for _, m := range cache.backing.mappings {
		shrunk += mappedResidentPages(t, m)
	}
	cache.mu.Unlock()
	if shrunk != 8*mib/4096 {
		t.Fatalf("physical pages not returned: %d", shrunk)
	}
	if got := cache.Stats().ResidentPayload; got != 8*mib {
		t.Fatalf("resident budget %d", got)
	}
}

func TestCOWCacheAgeOnlyMarksAndHitRevives(t *testing.T) {
	cache, err := NewElasticCache(4*cowBlockSize, 2*cowBlockSize, 4*cowBlockSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cache.Close() })
	disk := cachedCOW(t, cache, 4, nil)
	for i := 0; i < 3; i++ {
		writePage(t, disk, i, byte(0x40+i))
	}
	if err := disk.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Millisecond)
	if expired := cache.AgeClean(time.Millisecond); expired != 3*cowBlockSize {
		t.Fatalf("expired=%d", expired)
	}
	if got := cache.Stats(); got.Used != 3*cowBlockSize || got.ExpiredClean != 3*cowBlockSize {
		t.Fatalf("aging discarded pages: %+v", got)
	}
	checkRead(t, disk, 0, bytes.Repeat([]byte{0x40}, cowBlockSize))
	if got := cache.Stats(); got.ExpiredClean != 2*cowBlockSize {
		t.Fatalf("hot page remained expired: %+v", got)
	}
	if ok, err := cache.TryResizeCapacity(2 * cowBlockSize); err != nil || !ok {
		t.Fatalf("shrink %v %v", ok, err)
	}
	if got := cache.Stats(); got.Capacity != 2*cowBlockSize || got.Used != 2*cowBlockSize {
		t.Fatalf("bad shrink: %+v", got)
	}
	checkRead(t, disk, 0, bytes.Repeat([]byte{0x40}, cowBlockSize))
}

func TestCOWCacheAgeObservesEntireIdlePrefix(t *testing.T) {
	const pageCount = cleanAgeBatchPages + 1
	// Populate Clean metadata with a known last-access time, without a
	// wall-clock sleep or writing 32 MiB of unrelated fixture data.
	disk := &Disk{}
	cache := &Cache{started: time.Now().Add(-time.Minute), pages: make(map[cacheKey]*cachePage, pageCount)}
	for block := range int64(pageCount) {
		key := cacheKey{disk, block}
		p := &cachePage{key: key, state: cacheClean, zero: true}
		cache.pages[key] = p
		cache.clean.push(p)
	}
	last := cache.clean.last
	last.zero = false
	last.data = &[cowBlockSize]byte{0x67}

	if idle := cache.AgeClean(time.Second); idle != pageCount*cowBlockSize {
		t.Fatalf("first observation accounted for %d of %d bytes", idle, pageCount*cowBlockSize)
	}
	var buf [1]byte
	n, err := cache.read(context.Background(), disk, buf[:], last.key.block*cowBlockSize)
	if err != nil || n != len(buf) || buf[0] != 0x67 {
		t.Fatalf("idle page hit: n=%d byte=%x err=%v", n, buf[0], err)
	}
	if s := cache.BudgetSnapshot(); s.Expired != (pageCount-1)*cowBlockSize || s.Used != pageCount*cowBlockSize {
		t.Fatalf("reading a marked page changed the wrong counters: %+v", s)
	}
}

// Concurrent I/O must never observe an unmapped or unprepared page while
// physical capacity is growing or shrinking in the background.
// Race coverage: resizing and I/O mutate the shared cache capacity and ownership state.
func TestRaceElasticCacheConcurrentResizeIO(t *testing.T) {
	const miB = 1 << 20
	cache, err := NewElasticCache(32*miB, 16*miB, 8*miB)
	if err != nil {
		t.Fatal(err)
	}
	disk := cachedCOW(t, cache, 16*1024, nil)
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for goroutine := 0; goroutine < 6; goroutine++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			payload := bytes.Repeat([]byte{byte(worker + 1)}, cowBlockSize)
			for i := 0; i < 400; i++ {
				offset := int64(((i*97 + worker*11) % 4096) * cowBlockSize)
				if _, err := disk.WriteAt(payload, offset); err != nil {
					errs <- err
					return
				}
				b := make([]byte, cowBlockSize)
				if _, err := disk.ReadAt(b, offset); err != nil {
					errs <- err
					return
				}
			}
		}(goroutine)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 120; i++ {
			target := uint64(8 * miB)
			if i%3 == 0 {
				target = 32 * miB
			}
			if i%3 == 1 {
				target = 16 * miB
			}
			if _, err := cache.TryResizeCapacity(target); err != nil {
				errs <- err
				return
			}
			runtime.Gosched()
		}
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if err := disk.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
}

// Root and data writable layers share one elastic page budget, even when
// they use the same logical block numbers.
func TestElasticCacheMultipleDisksShareCapacity(t *testing.T) {
	const miB = uint64(1 << 20)
	c, err := NewElasticCache(16*miB, 8*miB, 8*miB)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	root := cachedCOW(t, c, 4096, nil)
	data := cachedCOW(t, c, 4096, nil)
	for i := 0; i < 256; i++ {
		writePage(t, root, i, 0x62)
		writePage(t, data, i, 0x91)
	}
	if err := c.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s := c.Stats(); s.Used != 2*256*cowBlockSize || s.Capacity != 8*miB {
		t.Fatalf("disks did not share one budget: %+v", s)
	}
	ok, err := c.TryResizeCapacity(16 * miB)
	if err != nil || !ok {
		t.Fatalf("growth: %v %v", ok, err)
	}
	checkRead(t, root, 0, bytes.Repeat([]byte{0x62}, cowBlockSize))
	checkRead(t, data, 0, bytes.Repeat([]byte{0x91}, cowBlockSize))
	if ok, err := c.TryResizeCapacity(8 * miB); err != nil || !ok {
		t.Fatalf("clean shrink: %v %v", ok, err)
	}
	checkRead(t, root, 12, bytes.Repeat([]byte{0x62}, cowBlockSize))
	checkRead(t, data, 12, bytes.Repeat([]byte{0x91}, cowBlockSize))
}

func TestElasticCacheSubsegmentPhysicalBudget(t *testing.T) {
	if !ElasticCacheSupported() {
		t.Skip("elastic cache requires independently chargeable 4 KiB pages")
	}
	const first = cowBlockSize
	const larger = elasticSegmentBytes + cowBlockSize
	cache, err := NewElasticCache(larger, first, first)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	// Neither the untouched part of a new segment nor the retired slots of
	// an existing segment may become resident outside the granted budget.
	for _, size := range []uint64{first, larger, first, larger} {
		if ok, err := cache.TryResizeCapacity(size); !ok || err != nil {
			t.Fatalf("resize to %d: ok=%v err=%v", size, ok, err)
		}
		var pages int
		for _, m := range cache.backing.mappings {
			pages += mappedResidentPages(t, m)
		}
		if got := uint64(pages) * cowBlockSize; got != size {
			t.Fatalf("budget %d, kernel reports %d resident bytes", size, got)
		}
	}
}

func TestResizeRollbackKeepsCleanEvictions(t *testing.T) {
	if !ElasticCacheSupported() {
		t.Skip("elastic cache requires independently chargeable 4 KiB pages")
	}
	cache, err := NewElasticCache(4*cowBlockSize, 0, 4*cowBlockSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cache.Close() })
	d := cachedCOW(t, cache, 4, nil)
	for i := range 3 {
		writePage(t, d, i, byte(i+1))
	}
	if err := d.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Withhold the one unused slot. The single Clean eviction succeeds, but
	// backing.reclaim cannot release both slots and keeps the old charge.
	cache.mu.Lock()
	held := cache.backing.take()
	cache.mu.Unlock()
	ok, evicted, err := cache.TryResizeCapacityWithEvictions(2 * cowBlockSize)
	cache.mu.Lock()
	cache.backing.put(held)
	cache.mu.Unlock()
	if err == nil || ok || evicted != 1 || cache.Err() != nil {
		t.Fatalf("shrink: ok=%t evicted=%d err=%v sticky=%v", ok, evicted, err, cache.Err())
	}
	if got := cache.BudgetSnapshot(); got.Capacity != 4*cowBlockSize || got.Resident != got.Capacity || got.Used != 2*cowBlockSize {
		t.Fatalf("unexpected rollback: %+v", got)
	}
	if ok, evicted, err := cache.TryResizeCapacityWithEvictions(2 * cowBlockSize); err != nil || !ok || evicted != 0 {
		t.Fatalf("retry: ok=%t evicted=%d err=%v", ok, evicted, err)
	}
	for i := range 3 {
		checkRead(t, d, i, bytes.Repeat([]byte{byte(i + 1)}, cowBlockSize))
	}
}

func TestResizeRollbackReportsFatalOutsideLocks(t *testing.T) {
	if !ElasticCacheSupported() {
		t.Skip("elastic cache requires independently chargeable 4 KiB pages")
	}
	cache, err := NewElasticCache(4*cowBlockSize, cowBlockSize, 4*cowBlockSize)
	if err != nil {
		t.Fatal(err)
	}
	// Inject a backing count that both the requested shrink and its rollback
	// cannot restore from available pages. Neither operation touches memory.
	cache.backing.resident += len(cache.backing.available) + 1
	reported := make(chan error, 1)
	cache.SetFatalHandler(func(fatal error) {
		if got := cache.Close(); got != fatal {
			t.Errorf("close error %v, expected sticky error %v", got, fatal)
		}
		reported <- fatal
	})
	resized := make(chan error, 1)
	go func() {
		_, err := cache.TryResizeCapacity(cowBlockSize)
		resized <- err
	}()
	select {
	case got := <-resized:
		select {
		case fatal := <-reported:
			if got == nil || got != fatal {
				t.Fatalf("resize error %v, reported %v", got, fatal)
			}
		default:
			t.Fatal("fatal handler did not run")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("fatal handler could not close cache after rollback")
	}
}

func TestCacheAdmissionEvictionsAndUpperMissesByDisk(t *testing.T) {
	cache, err := NewElasticCache(4*cowBlockSize, 0, 2*cowBlockSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cache.Close() })
	a := cachedCOW(t, cache, 4, nil, WithCheckpoint("a", ""))
	b := cachedCOW(t, cache, 4, nil, WithCheckpoint("b", ""))
	writePage(t, a, 0, 0x31)
	writePage(t, a, 1, 0x32)
	if err := a.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	writePage(t, b, 0, 0x42)
	if err := b.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	counts := func(d *Disk, evictions, misses uint64) {
		t.Helper()
		s := d.BackendStats()
		if s["diff_cache_admission_evicted_pages"] != evictions || s["diff_cache_upper_read_miss_pages"] != misses {
			t.Fatalf("wanted %d replaced, %d missed: %+v", evictions, misses, s)
		}
	}
	counts(a, 1, 0)
	counts(b, 0, 0)
	checkRead(t, a, 0, bytes.Repeat([]byte{0x31}, cowBlockSize))
	counts(a, 2, 1)
	if ok, evicted, err := cache.TryResizeCapacityWithEvictions(cowBlockSize); err != nil || !ok || evicted != 1 {
		t.Fatalf("shrink: ok=%t evicted=%d err=%v", ok, evicted, err)
	}
	counts(b, 0, 0)
	checkRead(t, b, 0, []byte{0x42})
	counts(b, 0, 1)
}

// Race coverage: physical growth publishes capacity while foreground reads,
// a waiting writer and cancellation share the cache's admission state.
func TestRaceCacheFullWriterWaitsForConfirmedGrowth(t *testing.T) {
	const mib = 1 << 20
	cache, err := NewElasticCache(4*mib, 0, cowBlockSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cache.Close() })
	d := cachedCOW(t, cache, 4, nil)
	writePage(t, d, 0, 0x61)
	if err := d.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Hold the next physical preparation outside the I/O lock. Cancel the
	// remaining grant after that step to exercise partial-prefix accounting.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	preparing, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	waiting := make(chan struct{}, 1)
	cache.hooks.beforeGrowStep = func() { close(preparing); <-release }
	cache.hooks.waiting = func() {
		select {
		case waiting <- struct{}{}:
		default:
		}
	}
	grown := make(chan error, 1)
	go func() { _, err := cache.ApplyGrantedGrowth(ctx, 4*mib); grown <- err }()
	select {
	case <-preparing:
	case <-time.After(3 * time.Second):
		t.Fatal("growth never reached physical preparation")
	}
	wrote := make(chan error, 1)
	go func() { _, err := d.WriteAt(bytes.Repeat([]byte{0x62}, cowBlockSize), cowBlockSize); wrote <- err }()
	select {
	case <-waiting:
	case <-wrote:
		t.Fatal("new writer replaced the buffered page during growth")
	case <-time.After(3 * time.Second):
		t.Fatal("writer failed to enter admission wait")
	}
	checkRead(t, d, 0, []byte{0x61})
	cancel()
	unblock()
	if err := <-grown; !errors.Is(err, context.Canceled) {
		t.Fatalf("partial grant returned %v", err)
	}
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
	s := cache.BudgetSnapshot()
	if s.Capacity != mib+cowBlockSize || s.Resident != s.Capacity {
		t.Fatalf("incorrect applied prefix: %+v", s)
	}
	stats := d.BackendStats()
	if stats["diff_cache_admission_evicted_pages"] != uint64(0) {
		t.Fatalf("confirmed growth evicted cached data: %+v", stats)
	}
	checkRead(t, d, 0, []byte{0x61})
	checkRead(t, d, 1, []byte{0x62})
}

// Race coverage: request cancellation must release a waiting writer while an
// independent grant preparation is held, without changing the cached hot page.
func TestRaceCacheFullWriterCancellationDuringGrantedGrowth(t *testing.T) {
	const mib = 1 << 20
	cache, err := NewElasticCache(4*mib, 0, cowBlockSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cache.Close() })
	d := cachedCOW(t, cache, 4, nil)
	writePage(t, d, 0, 0x71)
	if err := d.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}

	growthCtx, cancelGrowth := context.WithCancel(context.Background())
	writeCtx, cancelWrite := context.WithCancel(context.Background())
	preparing, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	waiting := make(chan struct{}, 1)
	cache.hooks.beforeGrowStep = func() { close(preparing); <-release }
	cache.hooks.waiting = func() {
		select {
		case waiting <- struct{}{}:
		default:
		}
	}
	growthDone := make(chan struct{})
	var writerDone chan struct{}
	t.Cleanup(func() {
		cancelWrite()
		cancelGrowth()
		unblock()
		for _, done := range []chan struct{}{growthDone, writerDone} {
			if done == nil {
				continue
			}
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Error("cache growth or writer did not stop during cleanup")
			}
		}
	})
	grown := make(chan error, 1)
	go func() {
		defer close(growthDone)
		_, err := cache.ApplyGrantedGrowth(growthCtx, 4*mib)
		grown <- err
	}()
	select {
	case <-preparing:
	case <-time.After(3 * time.Second):
		t.Fatal("growth never reached physical preparation")
	}
	type writeResult struct {
		n   int
		err error
	}
	wrote := make(chan writeResult, 1)
	writerDone = make(chan struct{})
	go func() {
		defer close(writerDone)
		n, err := d.WriteAtContext(writeCtx, bytes.Repeat([]byte{0x72}, cowBlockSize), cowBlockSize)
		wrote <- writeResult{n, err}
	}()
	select {
	case <-waiting:
	case result := <-wrote:
		t.Fatalf("writer did not wait for the held grant: %+v", result)
	case <-time.After(3 * time.Second):
		t.Fatal("writer failed to enter admission wait")
	}
	cancelWrite()
	select {
	case result := <-wrote:
		if result.n != 0 || !errors.Is(result.err, context.Canceled) {
			t.Fatalf("cancelled writer returned %d, %v", result.n, result.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("request cancellation waited for physical growth")
	}
	select {
	case <-growthDone:
		t.Fatal("physical growth escaped its independent gate")
	default:
	}
	checkRead(t, d, 0, bytes.Repeat([]byte{0x71}, cowBlockSize))
	stats := d.BackendStats()
	if stats["diff_cache_admission_evicted_pages"] != uint64(0) || stats["diff_cache_upper_read_miss_pages"] != uint64(0) {
		t.Fatalf("cancelled admission lost the cached hot page: %+v", stats)
	}
	if d.blockDirty(1) {
		t.Fatal("cancelled admission published a new upper page")
	}
	if s := cache.BudgetSnapshot(); s.Capacity != cowBlockSize || s.Resident != s.Capacity || s.Used != cowBlockSize || s.Dirty != 0 {
		t.Fatalf("cancelled writer changed the held grant's baseline: %+v", s)
	}

	cancelGrowth()
	unblock()
	select {
	case err := <-grown:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled partial grant returned %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cancelled physical growth failed to finish its prepared step")
	}
	if s := cache.BudgetSnapshot(); s.Capacity != mib+cowBlockSize || s.Resident != s.Capacity || s.Used != cowBlockSize || s.Dirty != 0 {
		t.Fatalf("incorrect installed prefix after cancellation: %+v", s)
	}
	checkRead(t, d, 0, bytes.Repeat([]byte{0x71}, cowBlockSize))
}

// A slow or silent node must not make every full-cache write pay a timer.
// Only a successful physical grant rearms the shared handoff window.
// Race coverage: the AfterFunc callback and foreground transitions synchronize
// grantWait, grantWaitUsed and changed while cancelling and rearming handoffs.
func TestRaceElasticGrowthHandoffExpiresOncePerGrant(t *testing.T) {
	cache, err := NewElasticCache(4*cowBlockSize, 0, cowBlockSize)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	wake := make(chan struct{}, 1)
	cache.SetBudgetNotifier(wake, cowBlockSize)
	cache.mu.Lock()
	for i := 0; i < 2; i++ {
		if !cache.waitForGrowthLocked() {
			cache.mu.Unlock()
			t.Fatal("writers did not share grant handoff")
		}
	}
	changed := cache.changeLocked()
	cache.mu.Unlock()
	select {
	case <-changed:
	case <-time.After(time.Second):
		t.Fatal("a stalled controller blocked writes")
	}
	cache.mu.Lock()
	again := cache.waitForGrowthLocked()
	cache.mu.Unlock()
	if again {
		t.Fatal("stalled controller rearmed handoff without a grant")
	}
	if ok, err := cache.ApplyGrantedGrowth(context.Background(), 2*cowBlockSize); !ok || err != nil {
		t.Fatal(ok, err)
	}
	cache.mu.Lock()
	rearmed := cache.waitForGrowthLocked()
	changed = cache.changeLocked()
	cache.mu.Unlock()
	if !rearmed {
		t.Fatal("new grant did not rearm handoff")
	}
	cache.CancelGrowthWait()
	select {
	case <-changed:
	default:
		t.Fatal("denial did not wake waiters")
	}
	cache.mu.Lock()
	denied := cache.waitForGrowthLocked()
	cache.mu.Unlock()
	if denied {
		t.Fatal("cold writes waited again during denial")
	}
}
