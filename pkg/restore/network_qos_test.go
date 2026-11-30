package restore

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/internal/chnetwork"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
)

func TestRewriteConfigPathsReplacesNetworkQoS(t *testing.T) {
	pps, zero, exact := uint64(100000), uint64(0), uint64(math.MaxUint64)
	input := []byte(`{"disks":[],"pmem":[{"file":"/old/runtime.bundle"}],"net":[{"id":"captured-net","tap":"old","mac":"02:00:00:00:80:01","num_queues":2,"offload_tso":false,"rate_limiter_config":{"bandwidth":{"size":42,"refill_time":7,"one_time_burst":12},"ops":{"size":43,"refill_time":8,"one_time_burst":13}}}]}`)
	before := bytes.Clone(input)
	for _, tc := range []struct {
		name           string
		policy         config.NetworkQoSConfig
		bandwidth, pps uint64
	}{
		{"replace both", config.NetworkQoSConfig{Bandwidth: "100MiB", PPS: &pps}, 104857600, 100000},
		{"clear ops", config.NetworkQoSConfig{Bandwidth: "1KiB"}, 1024, 0},
		{"clear bandwidth", config.NetworkQoSConfig{PPS: &pps}, 0, 100000},
		{"clear omitted", config.NetworkQoSConfig{}, 0, 0},
		{"clear explicit zero", config.NetworkQoSConfig{Bandwidth: "0", PPS: &zero}, 0, 0},
		{"exact integers", config.NetworkQoSConfig{Bandwidth: "9007199254740993", PPS: &exact}, 9007199254740993, math.MaxUint64},
	} {
		for _, backend := range []string{"tap", "tapfd"} {
			t.Run(tc.name+"/"+backend, func(t *testing.T) {
				p := pathRewrite{RuntimePath: "/new/runtime.bundle", NetworkQoS: tc.policy}
				if backend == "tap" {
					p.TargetTap = "fresh-tap"
				} else {
					p.IsTapFD = true
				}
				out, id, err := rewriteConfigPaths(input, p)
				if err != nil {
					t.Fatal(err)
				}
				if id != "captured-net" {
					t.Fatalf("device ID changed: %s", id)
				}
				var decoded struct {
					Net []struct {
						ID         string                       `json:"id"`
						MAC        string                       `json:"mac"`
						NumQueues  int                          `json:"num_queues"`
						OffloadTSO bool                         `json:"offload_tso"`
						Limiter    *chnetwork.RateLimiterConfig `json:"rate_limiter_config"`
					} `json:"net"`
				}
				if err := json.Unmarshal(out, &decoded); err != nil {
					t.Fatal(err)
				}
				net := decoded.Net[0]
				if net.ID != "captured-net" || net.MAC != "02:00:00:00:80:01" || net.NumQueues != 2 || net.OffloadTSO {
					t.Fatalf("captured device identity/topology changed: %s", out)
				}
				if tc.bandwidth == 0 && tc.pps == 0 {
					if net.Limiter != nil || bytes.Contains(out, []byte("rate_limiter_config")) {
						t.Fatalf("captured limiter survived unrestricted policy: %s", out)
					}
					return
				}
				if net.Limiter == nil {
					t.Fatal("current host limiter lost")
				}
				for name, item := range map[string]struct {
					bucket *chnetwork.TokenBucketConfig
					size   uint64
				}{
					"bandwidth": {net.Limiter.Bandwidth, tc.bandwidth},
					"pps":       {net.Limiter.Ops, tc.pps},
				} {
					if item.size == 0 {
						if item.bucket != nil {
							t.Fatalf("%s captured bucket survived: %+v", name, item.bucket)
						}
					} else if item.bucket == nil || item.bucket.Size != item.size || item.bucket.RefillTime != 1000 || item.bucket.OneTimeBurst != 0 {
						t.Fatalf("%s bucket=%+v, want exact size %d, refill 1000, burst 0", name, item.bucket, item.size)
					}
				}
			})
		}
	}
	if !bytes.Equal(input, before) {
		t.Fatal("rewriter mutated snapshot source bytes")
	}
}

func TestRewriteConfigPathsNetworkQoSWithoutNIC(t *testing.T) {
	input := []byte(`{"disks":[],"pmem":[{"file":"/old/runtime.bundle"}]}`)
	p := pathRewrite{RuntimePath: "/new/runtime.bundle", NetworkQoS: config.NetworkQoSConfig{Bandwidth: "1MiB"}}
	out, _, err := rewriteConfigPaths(input, p)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(out, []byte(`"net"`)) || bytes.Contains(out, []byte("rate_limiter_config")) {
		t.Fatalf("host policy created a captured NIC: %s", out)
	}
	p.NetworkQoS.Bandwidth = "invalid"
	if _, _, err := rewriteConfigPaths(input, p); err == nil || !strings.Contains(err.Error(), "resources.network.bandwidth") {
		t.Fatalf("invalid current host policy ignored: %v", err)
	}
}
