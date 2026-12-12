package sandbox

import (
	"fmt"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
)

// NormalizeCheckpointMode fixes the carrier of newly saved checkpoint data for
// one instance. Existing carriers retain their encoding. An empty mode selects
// local when checkpointing is enabled, and remains empty otherwise.
func NormalizeCheckpointMode(enabled bool, mode string) (string, error) {
	if !enabled {
		if mode != "" {
			return "", fmt.Errorf("checkpoint mode requires enable-checkpoint")
		}
		return "", nil
	}
	switch mode {
	case "", ctl.SnapshotModeLocal:
		return ctl.SnapshotModeLocal, nil
	case ctl.SnapshotModeBundle:
		return mode, nil
	default:
		return "", fmt.Errorf("invalid checkpoint mode %q: expected local or bundle", mode)
	}
}

func captureMode(req ctl.Request, opts RunOptions) (string, error) {
	if req.CheckpointID != "" && req.Type == ctl.TypeCheckpointSnapshotRequest {
		return NormalizeCheckpointMode(opts.EnableCheckpoint, opts.CheckpointMode)
	}
	return req.SnapshotMode()
}

// ValidateCheckpointCapacity checks the final configured capacity, including disk-only use.
func ValidateCheckpointCapacity(cfg *config.SandboxConfig, enabled bool) error {
	if !enabled {
		return nil
	}
	if cfg == nil {
		return fmt.Errorf("checkpoint requires sandbox configuration")
	}
	// Shape derivation may run before a source supplies its capacity. The
	// final runtime and restore paths require and check that resolved value.
	if cfg.Resources.Capacity.Memory == "" {
		return nil
	}
	capacity, err := cfg.CapacityMemoryBytes()
	if err != nil {
		return err
	}
	return memorycheckpoint.ValidateCapacity(capacity)
}
