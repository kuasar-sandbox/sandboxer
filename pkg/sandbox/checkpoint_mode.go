package sandbox

import (
	"fmt"

	"github.com/kuasar-sandbox/sandboxer/internal/checkpointmode"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
)

// NormalizeCheckpointMode validates the legacy automatic Live receive option.
//
// Deprecated: enable checkpointing without a mode. For explicit Live reception,
// set the mode on the receiving Holder.
func NormalizeCheckpointMode(enabled bool, mode string) (string, error) {
	return checkpointmode.Normalize(enabled, mode)
}

func captureMode(req ctl.Request, opts RunOptions) (string, error) {
	if req.CheckpointID != "" {
		// Named E and S descriptors always use the local codec policy.
		_, err := checkpointmode.Normalize(opts.EnableCheckpoint, opts.CheckpointMode)
		return ctl.SnapshotModeLocal, err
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
