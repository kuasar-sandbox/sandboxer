package resctl

import (
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
)

// A full but aged cache must not reacquire a node budget while no I/O occurs.
func TestElasticCacheExpiredCleanCannotTriggerIdleRegrowth(t *testing.T) {
	const MiB = uint64(1 << 20)
	s := diffstore.BudgetSnapshot{Capacity: 8 * MiB, Maximum: 64 * MiB, Used: 8 * MiB, Expired: 8 * MiB}
	if cacheHasGrowthDemand(s, 4*MiB) {
		t.Fatal("entirely expired clean data triggered idle regrowth")
	}
	s.Expired = 7 * MiB
	if cacheHasGrowthDemand(s, 4*MiB) {
		t.Fatal("one MiB of revived cache incorrectly reached the four MiB watermark")
	}
	// Hits move expired pages to the active LRU, so new demand can grow.
	s.Expired = 4 * MiB
	if !cacheHasGrowthDemand(s, 4*MiB) {
		t.Fatal("newly revived working set should trigger growth")
	}
	s.Expired = 0
	if !cacheHasGrowthDemand(s, 4*MiB) {
		t.Fatal("full active cache lost growth demand")
	}
}

func TestCacheGrowthMarginWithoutRecentAdmissions(t *testing.T) {
	const miB = uint64(1 << 20)
	for _, tc := range []struct {
		capacity, previousGrant, margin uint64
	}{
		{4, 4, 3},
		{12, 8, 9},
		{28, 16, 21},
		{60, 32, 32},
		{512, 32, 32},
		{512, 4, 8},
	} {
		if got := cacheGrowthMargin(tc.capacity*miB, tc.previousGrant*miB, 0, 0); got != tc.margin*miB {
			t.Errorf("capacity %d MiB, previous grant %d MiB: margin %d, want %d",
				tc.capacity, tc.previousGrant, got, tc.margin*miB)
		}
	}
}

func TestCacheForecastTracksAdmissionsAcrossCooldown(t *testing.T) {
	const mib = uint64(1 << 20)
	const capacity = 240 * mib
	now := time.Unix(100, 0)
	var rate cacheAdmissionRate
	rate.observe(now, 0)
	// At 100 MiB/s the controller needs 25 MiB of headroom for one
	// 250 ms rejection. Used alone would stop advancing on replacement.
	rate.observe(now.Add(10*time.Millisecond), mib/4096)
	if rate.bytesPerSecond != 0 {
		t.Fatal("used a partial sample")
	}
	rate.observe(now.Add(40*time.Millisecond), 4*mib/4096)
	margin := cacheGrowthMargin(capacity, 4*mib, rate.bytesPerSecond, 0)
	if margin != 25*mib {
		t.Fatalf("forecast margin %d, want 25 MiB", margin)
	}
	if got := cacheGrowthMargin(capacity, 4*mib, rate.bytesPerSecond, 500*time.Millisecond); got != 50*mib {
		t.Fatalf("longer cooldown produced %d", got)
	}
	if got := cacheGrowthMargin(capacity, 4*mib, rate.bytesPerSecond, time.Hour); got != cacheMaxLookahead {
		t.Fatalf("long cooldown exceeded lookahead bound: %d", got)
	}
	if got := cacheGrowthMargin(4*mib, 4*mib, rate.bytesPerSecond, time.Hour); got != 3*mib {
		t.Fatalf("small cache lost minimum active threshold: %d", got)
	}
	rate.observe(now.Add(2*time.Second), 4*mib/4096)
	if got := cacheGrowthMargin(capacity, 4*mib, rate.bytesPerSecond, 0); got != 8*mib {
		t.Fatalf("idle workload retained burst margin: %d", got)
	}
}
