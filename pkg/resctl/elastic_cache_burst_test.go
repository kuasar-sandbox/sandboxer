package resctl

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

// Opt-in >1GiB host-memory test, intended for both x86 and ARM validation
// nodes, not small developer VMs or every PR test suite.
func TestElasticCacheBurst768(t *testing.T) {
	if os.Getenv("KUASAR_CACHE_BURST_TEST") != "1" {
		t.Skip("set KUASAR_CACHE_BURST_TEST=1 on a memory-rich validation node")
	}
	const mib = 1 << 20
	const total = 768 * mib
	const maximum = 1024 * mib
	root := t.TempDir()
	sock := filepath.Join(root, "budget.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	done := make(chan struct{})
	var mu sync.Mutex
	var reserved uint64
	var requests int
	go func() {
		defer close(done)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			req, err := resource.ReadMessage(conn)
			if err != nil {
				return
			}
			var res *resource.Message
			switch req.Type {
			case resource.TypeAdmit:
				res = &resource.Message{Type: resource.TypeAdmitResponse, Status: resource.StatusAdmitted, Token: "burst-cache-token",
					ClientFeatures: []string{resource.FeatureCacheBudgetV1}}
			case resource.TypeRequestCacheBudget:
				mu.Lock()
				requests++
				if req.CacheCurrent > reserved || req.CacheMaximum != maximum {
					res = &resource.Message{Type: resource.TypeError, Msg: "cache baseline"}
				} else {
					reserved = req.CacheCurrent
					add := min(req.CacheRequested, maximum-reserved)
					reserved += add
					res = &resource.Message{Type: resource.TypeCacheBudgetResponse, CacheGranted: add, CacheReservation: reserved}
				}
				mu.Unlock()
			default:
				res = &resource.Message{Type: resource.TypeError, Msg: "unexpected rpc"}
			}
			if resource.WriteMessage(conn, res) != nil {
				return
			}
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := &resource.Client{SocketPath: sock}
	if err := client.Connect(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close(); <-done }()
	_, err = client.Admit(resource.AdmitParams{SandboxID: "burst", CacheMaximum: maximum, ClientFeatures: []string{resource.FeatureCacheBudgetV1}})
	if err != nil {
		t.Fatal(err)
	}
	h := &ControllerHooks{
		opts: ControllerHookOptions{SocketPath: sock, SandboxID: "burst"}, client: client,
		lifetimeCtx: ctx, admitted: true, connected: true, cacheSupported: true, cacheMaximum: maximum,
		cacheWake: make(chan struct{}, 1), reconnectWake: make(chan struct{}, 1),
	}
	cache, stop, err := NewCacheWithBudget(ctx, h, maximum, maximum/2, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { stop(); _ = cache.Close() }()
	disk, err := diffstore.OpenDisk(filepath.Join(root, "disk.diff"), nil, diffstore.DiffInit{CreateSize: total},
		diffstore.WithCache(cache))
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	buffer := make([]byte, mib)
	writeLatency := make([]time.Duration, 0, 768)
	start := time.Now()
	for i := 0; i < 768; i++ {
		for j := range buffer {
			buffer[j] = byte((i + j) % 251)
		}
		one := time.Now()
		if _, err := disk.WriteAt(buffer, int64(i*mib)); err != nil {
			t.Fatal(err)
		}
		writeLatency = append(writeLatency, time.Since(one))
	}
	writeElapsed := time.Since(start)
	sort.Slice(writeLatency, func(i, j int) bool { return writeLatency[i] < writeLatency[j] })
	t.Logf("1MiB foreground write latency p50=%v p99=%v max=%v",
		writeLatency[len(writeLatency)/2],
		writeLatency[len(writeLatency)*99/100], writeLatency[len(writeLatency)-1])
	if err := disk.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("burst write completed, cache (before sequential reads): %+v, admission evictions: %v",
		cache.BudgetSnapshot(), disk.BackendStats()["diff_cache_admission_evicted_pages"])
	if snap := cache.BudgetSnapshot(); snap.Capacity != snap.Resident || snap.Used > snap.Capacity {
		t.Fatalf("invalid physical/cache accounting after burst: %+v", snap)
	}
	start = time.Now()
	for pass := 0; pass < 8; pass++ {
		for i := 0; i < 768; i++ {
			if _, err := disk.ReadAt(buffer, int64(i*mib)); err != nil {
				t.Fatal(err)
			}
			if buffer[0] != byte(i%251) || buffer[len(buffer)-1] != byte((i+len(buffer)-1)%251) {
				t.Fatalf("corrupted data pass=%d block=%d", pass, i)
			}
		}
		snap := cache.BudgetSnapshot()
		t.Logf("read pass %d: %v, cache resident=%dMiB used=%dMiB", pass, time.Since(start), snap.Resident/mib, snap.Used/mib)
		if snap.Capacity >= total && snap.Used >= total {
			break
		}
		start = time.Now()
	}
	s := cache.BudgetSnapshot()
	mu.Lock()
	n := requests
	finalGranted := reserved
	mu.Unlock()
	t.Logf("write+drain elapsed %v, logical use=%d MiB, cap=%d MiB, physical=%d MiB, node grant=%d MiB, rpc=%d",
		writeElapsed, s.Used/mib, s.Capacity/mib, s.Resident/mib, finalGranted/mib, n)
	if s.Capacity < total || s.Used < total || s.Resident < total {
		t.Fatalf("repeated hot reads failed to grow/retain the 768MiB working set: %+v", s)
	}
	if n > 200 {
		t.Fatalf("too many node grant RPCs: %d", n)
	}
}

// A denied grant must keep the original physical baseline through cooldown.
// Stop issuing I/O after the denial so the retry must wake the worker itself.
func TestElasticCacheRetriesZeroGrantAfterCooldown(t *testing.T) {
	const mib = 1 << 20
	const cooldown = 300 * time.Millisecond
	attempts := make(chan time.Time, 8)
	var denied bool
	server := startReservationServer(t, func(req resource.Message) (*resource.Message, bool) {
		switch req.Type {
		case resource.TypeAdmit:
			return &resource.Message{Type: resource.TypeAdmitResponse, Token: "retry-cache",
				Status: resource.StatusAdmitted, GrantedInitialAlloc: req.StartupBudgetMemory,
				GrantedInitialCache: req.CacheInitial, ClientFeatures: []string{resource.FeatureCacheBudgetV1}}, false
		case resource.TypeRequestCacheBudget:
			delta := req.CacheRequested
			if delta > 0 {
				attempts <- time.Now()
				if !denied {
					denied = true
					delta = 0
				}
			}
			return &resource.Message{Type: resource.TypeCacheBudgetResponse, CacheGranted: delta,
				CacheReservation: req.CacheCurrent + delta, CooldownMs: cooldown.Milliseconds()}, false
		default:
			return &resource.Message{Type: resource.TypeAck}, false
		}
	})
	cfg := testControllerConfig(t, server.sock)
	cfg.Resources.DiffCOW.CacheSize = "64MiB"
	hooks := newAdmittedHooks(t, server, cfg, 0)
	cache, stop, err := NewCacheWithBudget(context.Background(), hooks, 64*mib, 32*mib, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { stop(); _ = cache.Close() }()
	disk, err := diffstore.OpenDisk(filepath.Join(t.TempDir(), "retry.diff"), nil, diffstore.DiffInit{CreateSize: 16 * mib},
		diffstore.WithCache(cache), diffstore.WithCheckpoint("retry", ""))
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	if _, err := disk.WriteAt(make([]byte, mib), 0); err != nil {
		t.Fatal(err)
	}
	nextAttempt := func() time.Time {
		t.Helper()
		select {
		case at := <-attempts:
			return at
		case <-time.After(3 * time.Second):
			t.Fatal("missing growth request")
			return time.Time{}
		}
	}
	first := nextAttempt()
	if s := cache.BudgetSnapshot(); s.Capacity != 4*mib || s.Resident != s.Capacity {
		t.Fatalf("denial changed baseline: %+v", s)
	}
	second := nextAttempt()
	if delay := second.Sub(first); delay < cooldown || delay >= cacheIdleTick {
		t.Fatalf("retry after %s, want cooldown before the maintenance tick", delay)
	}
	for deadline := time.Now().Add(time.Second); ; {
		s := cache.BudgetSnapshot()
		if s.Capacity == 12*mib && s.Resident == s.Capacity {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("8 MiB grant not applied: %+v", s)
		}
		time.Sleep(time.Millisecond)
	}
}

// Replay the same page admissions against the two watermarks with a virtual
// clock. The disk, cache replacement and v4 writeback use their normal paths.
// The first grow is denied; after a 250 ms cooldown only 8 MiB is available.
func TestElasticCacheBurstRetainsPrefillThroughDeniedGrant(t *testing.T) {
	const mib = 1 << 20
	const start = 32 * mib
	const size = 36 * mib
	const interval = time.Second / 64 // one MiB per interval
	for _, forecast := range []bool{false, true} {
		name := "grant-only"
		if forecast {
			name = "admission-rate"
		}
		t.Run(name, func(t *testing.T) {
			cache, err := diffstore.NewElasticCache(64*mib, 16*mib, start)
			if err != nil {
				t.Fatal(err)
			}
			defer cache.Close()
			disk, err := diffstore.OpenDisk(filepath.Join(t.TempDir(), "prefill.diff"), nil, diffstore.DiffInit{CreateSize: size}, diffstore.WithCache(cache), diffstore.WithCheckpoint("prefill", ""))
			if err != nil {
				t.Fatal(err)
			}
			defer disk.Close()
			buf := make([]byte, mib)
			now := time.Unix(100, 0)
			var rate cacheAdmissionRate
			rate.observe(now, 0)
			var retryAt time.Time
			for off := 0; off < size; off += len(buf) {
				buf[0] = byte(off/mib + 1)
				if _, err := disk.WriteAt(buf, int64(off)); err != nil {
					t.Fatal(err)
				}
				now = now.Add(interval)
				s := cache.BudgetSnapshot()
				rate.observe(now, s.Demand)
				speed := rate.bytesPerSecond
				if !forecast {
					speed = 0
				}
				if s.Capacity == start && cacheHasGrowthDemand(s, cacheGrowthMargin(start, 4*mib, speed, 0)) {
					if retryAt.IsZero() {
						retryAt = now.Add(cacheRetryWait)
					} else if !now.Before(retryAt) {
						if ok, err := cache.TryResizeCapacity(start + 8*mib); err != nil || !ok {
							t.Fatalf("apply grant: %t %v", ok, err)
						}
					}
				}
			}
			if err := disk.Drain(context.Background()); err != nil {
				t.Fatal(err)
			}
			evicted := disk.BackendStats()["diff_cache_admission_evicted_pages"].(uint64)
			// This check is before any read of the file. Probe its first page
			// directly afterwards, so a sequential warmup cannot hide a miss.
			if _, err := disk.ReadAt(buf[:4096], 0); err != nil || buf[0] != 1 {
				t.Fatalf("first page %d, err %v", buf[0], err)
			}
			missed := disk.BackendStats()["diff_cache_upper_read_miss_pages"].(uint64)
			t.Logf("prefill admission evictions=%d first read misses=%d", evicted, missed)
			if forecast && (evicted != 0 || missed != 0) {
				t.Fatalf("lost prefill: evicted=%d missed=%d", evicted, missed)
			}
			if !forecast && (evicted != 4*mib/4096 || missed != 1) {
				t.Fatalf("control did not reproduce loss: evicted=%d missed=%d", evicted, missed)
			}
		})
	}
}
