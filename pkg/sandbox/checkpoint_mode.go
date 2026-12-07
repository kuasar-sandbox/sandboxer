package sandbox

import (
	"fmt"

	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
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
