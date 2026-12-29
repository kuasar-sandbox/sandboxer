package config

import (
	"errors"
	"fmt"

	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
	"gopkg.in/yaml.v3"
)

// RestoreNetworkFiles replaces only matching cold ephemeral network binds.
// Each value is the complete text. Nil preserves a file and "" clears it.
type RestoreNetworkFiles struct {
	Hosts      *string `yaml:"hosts,omitempty"`
	ResolvConf *string `yaml:"resolv_conf,omitempty"`
}

// UnmarshalYAML rejects unknown names, nulls and scalar coercion for the
// opt-in policy. Do not silently drop a request to change resolver state.
func (r *RestoreConfig) UnmarshalYAML(node *yaml.Node) error {
	var fields map[string]yaml.Node
	if err := node.Decode(&fields); err != nil {
		return err
	}
	if n, ok := fields["network_files"]; ok {
		if n.Kind != yaml.MappingNode || len(n.Content) == 0 {
			return errors.New("restore.network_files requires a nonempty mapping")
		}
		for i := 0; i < len(n.Content); i += 2 {
			k, v := n.Content[i], n.Content[i+1]
			if k.Value != "hosts" && k.Value != "resolv_conf" {
				return fmt.Errorf("restore.network_files: unknown field %q", k.Value)
			}
			if v.Kind != yaml.ScalarNode || v.Tag != "!!str" {
				return fmt.Errorf("restore.network_files.%s must be text", k.Value)
			}
		}
	}
	type plain RestoreConfig
	return node.Decode((*plain)(r))
}

// Proto returns the optional payload for a single Restore request.
func (f *RestoreNetworkFiles) Proto() *proto.NetworkFiles {
	if f == nil {
		return nil
	}
	return &proto.NetworkFiles{Hosts: f.Hosts, ResolvConf: f.ResolvConf}
}
