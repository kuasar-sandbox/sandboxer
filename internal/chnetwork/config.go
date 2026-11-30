// Package chnetwork translates resolved host network limits into Cloud
// Hypervisor's matching cold-start and restore token-bucket representations.
package chnetwork

import (
	"fmt"
	"strings"
)

// RefillTimeMS is the time to refill a bucket at its configured nominal rate.
// It is not a periodic all-at-once refill or a one-second blocking interval.
const RefillTimeMS uint64 = 1000

type TokenBucketConfig struct {
	Size         uint64 `json:"size"`
	OneTimeBurst uint64 `json:"one_time_burst"`
	RefillTime   uint64 `json:"refill_time"`
}

// RateLimiterConfig matches the native Cloud Hypervisor v51.1 JSON shape.
type RateLimiterConfig struct {
	Bandwidth *TokenBucketConfig `json:"bandwidth,omitempty"`
	Ops       *TokenBucketConfig `json:"ops,omitempty"`
}

// NewRateLimiter uses one second of tokens per bucket and no extra one-time
// burst. CH starts the ordinary bucket full and can refill it after idle.
func NewRateLimiter(bandwidth, pps uint64) *RateLimiterConfig {
	if bandwidth == 0 && pps == 0 {
		return nil
	}
	c := &RateLimiterConfig{}
	if bandwidth != 0 {
		c.Bandwidth = &TokenBucketConfig{Size: bandwidth, RefillTime: RefillTimeMS}
	}
	if pps != 0 {
		c.Ops = &TokenBucketConfig{Size: pps, RefillTime: RefillTimeMS}
	}
	return c
}

// CLI returns only the rate-limit portion of CH's --net argument.
func (c *RateLimiterConfig) CLI() string {
	if c == nil {
		return ""
	}
	var parts []string
	if b := c.Bandwidth; b != nil {
		parts = append(parts, fmt.Sprintf("bw_size=%d,bw_one_time_burst=%d,bw_refill_time=%d", b.Size, b.OneTimeBurst, b.RefillTime))
	}
	if b := c.Ops; b != nil {
		parts = append(parts, fmt.Sprintf("ops_size=%d,ops_one_time_burst=%d,ops_refill_time=%d", b.Size, b.OneTimeBurst, b.RefillTime))
	}
	return strings.Join(parts, ",")
}
