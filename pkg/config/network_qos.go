package config

import (
	"fmt"

	"github.com/kuasar-sandbox/sandboxer/pkg/util"
	"gopkg.in/yaml.v3"
)

// NetworkQoSConfig is host-selected virtio-net policy. RX and TX use the same
// limits with independent budgets. Omitted or zero values are unrestricted.
// PPS retains presence so rendering an explicit zero keeps its overlay meaning.
// This policy is not part of portable Sandbox configuration.
type NetworkQoSConfig struct {
	Bandwidth string  `yaml:"bandwidth,omitempty"`
	PPS       *uint64 `yaml:"pps,omitempty"`
}

// NetworkQoSLimits contains resolved bytes/second and virtual frame operations
// per second. Zero means no limit for that dimension.
type NetworkQoSLimits struct {
	Bandwidth uint64
	PPS       uint64
}

// Clone preserves omitted-versus-zero PPS without sharing its mutable leaf.
func (c NetworkQoSConfig) Clone() NetworkQoSConfig {
	if c.PPS != nil {
		n := *c.PPS
		c.PPS = &n
	}
	return c
}

// Limits resolves the current host policy without changing it.
func (c NetworkQoSConfig) Limits() (NetworkQoSLimits, error) {
	var limits NetworkQoSLimits
	if c.Bandwidth != "" {
		n, err := util.ParseSize(c.Bandwidth)
		if err != nil {
			return NetworkQoSLimits{}, fmt.Errorf("resources.network.bandwidth must be a nonnegative whole-byte rate (got %q): %w", c.Bandwidth, err)
		}
		limits.Bandwidth = n
	}
	if c.PPS != nil {
		limits.PPS = *c.PPS
	}
	return limits, nil
}

func (c NetworkQoSConfig) Validate() error {
	_, err := c.Limits()
	return err
}

// UnmarshalYAML validates supplied leaves while preserving omitted leaves when
// ordinary host configuration files are decoded into the same value in order.
func (c *NetworkQoSConfig) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("resources.network must be a mapping")
	}
	seen := make(map[string]bool)
	for i := 0; i < len(node.Content); i += 2 {
		key, value := node.Content[i].Value, node.Content[i+1]
		// Match ordinary scalar YAML decoding while retaining strict type checks.
		if value.Kind == yaml.AliasNode && value.Alias != nil {
			value = value.Alias
		}
		if seen[key] {
			return fmt.Errorf("resources.network.%s duplicated", key)
		}
		seen[key] = true
		switch key {
		case "bandwidth":
			if value.Kind != yaml.ScalarNode || value.Tag == "!!null" || value.Value == "" {
				return fmt.Errorf("resources.network.bandwidth must be a nonnegative whole-byte rate")
			}
			candidate := NetworkQoSConfig{Bandwidth: value.Value}
			if err := candidate.Validate(); err != nil {
				return err
			}
			c.Bandwidth = value.Value
		case "pps":
			if value.Kind != yaml.ScalarNode || value.Tag != "!!int" {
				return fmt.Errorf("resources.network.pps must be a nonnegative integer")
			}
			var n uint64
			if err := value.Decode(&n); err != nil {
				return fmt.Errorf("resources.network.pps must be a nonnegative integer: %w", err)
			}
			c.PPS = &n
		default:
			return fmt.Errorf("field %s not found in type config.NetworkQoSConfig", key)
		}
	}
	return nil
}
