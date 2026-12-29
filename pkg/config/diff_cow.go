package config

import (
	"fmt"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
	"github.com/kuasar-sandbox/sandboxer/pkg/util"
	"gopkg.in/yaml.v3"
)

// DiffCOWConfig is host-selected policy for the sandbox's writable disks.
// MaxDirtySize is a subset of the shared CacheSize, not an extra pool. Empty or
// zero limits impose no additional restriction. Discard
// selects the cold-launch ext4 mount policy; it cannot reconfigure restored
// mounts. None of these fields is included in portable Sandbox configuration.
type DiffCOWConfig struct {
	CacheSize             string  `yaml:"cache_size,omitempty"`
	CacheIdleAfter        string  `yaml:"cache_idle_after,omitempty"`
	MaxDirtySize          string  `yaml:"max_dirty_size,omitempty"`
	Discard               string  `yaml:"discard,omitempty"`
	ReadBandwidth         string  `yaml:"read_bandwidth,omitempty"`
	WriteBandwidth        string  `yaml:"write_bandwidth,omitempty"`
	ReadIOPS              *uint64 `yaml:"read_iops,omitempty"`
	WriteIOPS             *uint64 `yaml:"write_iops,omitempty"`
	MaxDirtySizePerDisk   string  `yaml:"max_dirty_size_per_disk,omitempty"`
	ReadBandwidthPerDisk  string  `yaml:"read_bandwidth_per_disk,omitempty"`
	WriteBandwidthPerDisk string  `yaml:"write_bandwidth_per_disk,omitempty"`
	ReadIOPSPerDisk       *uint64 `yaml:"read_iops_per_disk,omitempty"`
	WriteIOPSPerDisk      *uint64 `yaml:"write_iops_per_disk,omitempty"`
}

// CacheIdleDuration is a Clean-page inactivity observation interval. It does not expire data.
func (c DiffCOWConfig) CacheIdleDuration() (time.Duration, error) {
	if c.CacheIdleAfter == "" {
		return 10 * time.Second, nil
	}
	d, err := time.ParseDuration(c.CacheIdleAfter)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("resources.diff_cow.cache_idle_after must be a positive duration (got %q)", c.CacheIdleAfter)
	}
	return d, nil
}

func (c *DiffCOWConfig) defaults() {
	if c.CacheSize == "" {
		c.CacheSize = "32MiB"
	}
	// Keep omitted limits unset until final resource-layer merging completes.
	// Preserve omitted Discard too: restore must distinguish no mount-policy
	// request from an explicit cold-only setting. DiscardMode resolves it.
}

// DiscardMode returns the cold-launch mount policy without changing c. An
// omitted Go value means auto; explicit empty YAML is rejected during decoding.
func (c DiffCOWConfig) DiscardMode() (string, error) {
	switch c.Discard {
	case "", proto.DiscardAuto:
		return proto.DiscardAuto, nil
	case proto.DiscardManual:
		return proto.DiscardManual, nil
	default:
		return "", fmt.Errorf("resources.diff_cow.discard must be auto or manual (got %q)", c.Discard)
	}
}

// ValidateSentryDiscard checks policy before a gVisor cold launch.
// Sentry punches freed ext4 data blocks automatically and has no FITRIM.
func (c DiffCOWConfig) ValidateSentryDiscard() error {
	mode, err := c.DiscardMode()
	if err != nil {
		return err
	}
	if mode == proto.DiscardManual {
		return fmt.Errorf("gvisor does not support resources.diff_cow.discard=manual or FITRIM")
	}
	return nil
}

func diffCOWSize(field, value string) (uint64, error) {
	n, err := util.ParseSize(value)
	if err != nil || n == 0 || n%4096 != 0 || n > uint64(int(^uint(0)>>1)) {
		return 0, fmt.Errorf("resources.diff_cow.%s must be a positive 4 KiB multiple fitting host address space (got %q)", field, value)
	}
	return n, nil
}

// ValidateExplicit validates supplied nonempty fields without applying defaults.
// The dirty <= cache relationship is checked only when both fields are supplied.
// Use Resolve or Bytes to validate a complete configuration before runtime use.
func (c DiffCOWConfig) ValidateExplicit() error {
	_, _, err := c.sizes(false)
	return err
}

// Resolve validates the complete policy and resolves its cache limits without
// changing c. Explicit field strings are preserved; an omitted dirty limit
// becomes zero (no extra dirty limit). Discard keeps its explicit/omitted
// representation; use DiscardMode when preparing a cold launch.
func (c DiffCOWConfig) Resolve() (DiffCOWConfig, error) {
	_, dirty, err := c.sizes(true)
	if err != nil {
		return DiffCOWConfig{}, err
	}
	c = c.Clone()
	c.defaults()
	if c.MaxDirtySize == "" {
		c.MaxDirtySize = fmt.Sprintf("%d", dirty)
	}
	return c, nil
}

// Bytes returns the fully resolved cache and dirty limits without changing c.
func (c DiffCOWConfig) Bytes() (uint64, uint64, error) {
	return c.sizes(true)
}

// sizes shares validation and default calculation between partial validation
// and final resolution. YAML decoding deliberately validates only each leaf.
func (c DiffCOWConfig) sizes(resolve bool) (uint64, uint64, error) {
	if err := c.validateQOS(); err != nil {
		return 0, 0, err
	}
	if _, err := c.CacheIdleDuration(); err != nil {
		return 0, 0, err
	}
	if _, err := c.DiscardMode(); err != nil {
		return 0, 0, err
	}
	if resolve {
		c.defaults()
	}
	var total, dirty uint64
	var err error
	if c.CacheSize != "" {
		total, err = diffCOWSize("cache_size", c.CacheSize)
		if err != nil {
			return 0, 0, err
		}
	}
	if c.MaxDirtySize != "" {
		dirty, err = diffCOWDirtySize("max_dirty_size", c.MaxDirtySize)
		if err != nil {
			return 0, 0, err
		}
	}
	if total != 0 && dirty > total {
		return 0, 0, fmt.Errorf("resources.diff_cow.max_dirty_size must be <= cache_size")
	}
	return total, dirty, nil
}

// Validate explicit empty/null values and unknown fields even when nested YAML
// custom decoding would otherwise bypass KnownFields. Preserve merge semantics.
func (c *DiffCOWConfig) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("resources.diff_cow must be a mapping")
	}
	seen := make(map[string]bool)
	for i := 0; i < len(node.Content); i += 2 {
		key, val := node.Content[i].Value, node.Content[i+1]
		if seen[key] {
			return fmt.Errorf("resources.diff_cow.%s duplicated", key)
		}
		seen[key] = true
		if handled, err := c.decodeQOSLeaf(key, val); handled {
			if err != nil {
				return err
			}
			continue
		}
		if key != "cache_size" && key != "max_dirty_size" && key != "discard" && key != "cache_idle_after" {
			return fmt.Errorf("field %s not found in type config.DiffCOWConfig", key)
		}
		if key == "cache_idle_after" {
			if val.Kind != yaml.ScalarNode || val.Tag != "!!str" || val.Value == "" {
				return fmt.Errorf("resources.diff_cow.cache_idle_after must be a positive duration string")
			}
			if _, err := (DiffCOWConfig{CacheIdleAfter: val.Value}).CacheIdleDuration(); err != nil {
				return err
			}
			c.CacheIdleAfter = val.Value
			continue
		}
		if key == "discard" {
			if val.Kind != yaml.ScalarNode || val.Tag != "!!str" || val.Value == "" {
				return fmt.Errorf("resources.diff_cow.discard must be auto or manual")
			}
			if _, err := (DiffCOWConfig{Discard: val.Value}).DiscardMode(); err != nil {
				return err
			}
			c.Discard = val.Value
			continue
		}
		if val.Kind != yaml.ScalarNode || val.Tag == "!!null" {
			return fmt.Errorf("resources.diff_cow.%s must be a size", key)
		}
		parse := diffCOWSize
		if key == "max_dirty_size" {
			parse = diffCOWDirtySize
		}
		if _, err := parse(key, val.Value); err != nil {
			return err
		}
		if key == "cache_size" {
			c.CacheSize = val.Value
		} else {
			c.MaxDirtySize = val.Value
		}
	}
	return nil
}
