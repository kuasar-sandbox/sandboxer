package live

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Keep latency measurements separate from correctness thresholds. These local
// observations cover scheduling and consumer backpressure; the VM case records
// Guest latency on a bandwidth-limited transport and actual capture sinks.
func TestLiveSchedulingQualification(t *testing.T) {
	for _, scenario := range []struct {
		name        string
		sourceWait  time.Duration
		consumeWait time.Duration
		streams     uint32
		background  bool
	}{
		{"foreground_only", 0, 0, 8, false},
		{"background_only", 0, 0, 8, true},
		{"background_full_speed", 0, 0, 8, true},
		{"slow_source", 2 * time.Millisecond, 0, 8, true},
		{"slow_consumer", 0, 2 * time.Millisecond, 8, true},
		{"one_stream", time.Millisecond, 0, 1, true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			backgroundRef, foregroundRef := testRef(t, "overlay/background"), testRef(t, "overlay/foreground")
			var wireBytes atomic.Uint64
			read := func(ctx context.Context, b []byte, off uint64) (int, error) {
				if scenario.sourceWait != 0 {
					select {
					case <-time.After(scenario.sourceWait):
					case <-ctx.Done():
						return 0, ctx.Err()
					}
				}
				for i := range b {
					b[i] = byte(off + uint64(i))
				}
				wireBytes.Add(uint64(len(b)))
				return len(b), nil
			}
			bgSource := &testSparse{size: 32 << 20, read: read}
			fgSource := &testSparse{size: 1 << 20, read: read}
			ctx, session := testSession(t, map[string]OpenArtifact{
				backgroundRef: testObject(t, backgroundRef, "overlay", bgSource, nil),
				foregroundRef: testObject(t, foregroundRef, "overlay", fgSource, nil),
			}, scenario.streams)
			var wg sync.WaitGroup
			failures := make(chan error, 4)
			var completed atomic.Int64
			var peak atomic.Uint64
			started := time.Now()
			var backgroundElapsed time.Duration
			if scenario.background {
				bg, err := session.Open(ctx, backgroundRef, true)
				if err != nil {
					t.Fatal(err)
				}
				defer bg.Close()
				for worker := range 4 {
					wg.Add(1)
					go func() {
						defer wg.Done()
						buf := make([]byte, 64<<10)
						for off := uint64(worker) * 8 << 20; off < uint64(worker+1)*8<<20; off += uint64(len(buf)) {
							if _, err := bg.ReadAt(Background(ctx), buf, off); err != nil {
								failures <- err
								return
							}
							completed.Add(1)
							if scenario.consumeWait != 0 {
								time.Sleep(scenario.consumeWait)
							}
						}
					}()
				}
				// Observe one real transfer before introducing foreground demand.
				for completed.Load() == 0 {
					select {
					case err := <-failures:
						t.Fatal(err)
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					case <-time.After(time.Millisecond):
					}
				}
			}
			if scenario.name == "background_only" {
				wg.Wait()
				close(failures)
				for err := range failures {
					t.Fatal(err)
				}
				if completed.Load() != 512 || wireBytes.Load() != 32<<20 {
					t.Fatal("background-only receive changed its exact byte count")
				}
				report, _ := json.Marshal(map[string]any{"scenario": scenario.name, "samples": 0, "background_mib_per_s": 32 / time.Since(started).Seconds(), "wire_payload_bytes": wireBytes.Load()})
				t.Log(string(report))
				return
			}
			openedAt := time.Now()
			fg, err := session.Open(ctx, foregroundRef, false)
			if err != nil {
				t.Fatal(err)
			}
			defer fg.Close()
			openElapsed := time.Since(openedAt)
			latencies := make([]float64, 128)
			var data [4096]byte
			for i := range latencies {
				begin := time.Now()
				if _, err := fg.ReadAt(ctx, data[:], uint64(i*7919)%((1<<20)-4096)); err != nil {
					t.Fatal(err)
				}
				latencies[i] = float64(time.Since(begin)) / float64(time.Millisecond)
				session.mu.Lock()
				inflight := session.backgroundBytes
				session.mu.Unlock()
				if inflight > peak.Load() {
					peak.Store(inflight)
				}
				if i == 0 && scenario.sourceWait != 0 && completed.Load() == 512 {
					t.Fatal("foreground waited for full background receive")
				}
			}
			wg.Wait()
			backgroundElapsed = time.Since(started)
			close(failures)
			for err := range failures {
				t.Fatal(err)
			}
			if scenario.background && completed.Load() != 512 {
				t.Fatal("background did not complete under demand")
			}
			if peak.Load() > 4<<20 {
				t.Fatal("background exceeded connection byte bound")
			}
			slices.Sort(latencies)
			mibPerSecond := 0.0
			if scenario.background {
				mibPerSecond = 32 / backgroundElapsed.Seconds()
			}
			report, _ := json.Marshal(map[string]any{"scenario": scenario.name, "samples": len(latencies), "p50_ms": latencies[63], "p95_ms": latencies[121], "p99_ms": latencies[126], "open_ms": float64(openElapsed) / float64(time.Millisecond), "background_mib_per_s": mibPerSecond, "sampled_background_inflight_bytes": peak.Load(), "wire_payload_bytes": wireBytes.Load()})
			t.Log(string(report))
		})
	}
}
