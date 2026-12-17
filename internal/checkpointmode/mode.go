// Package checkpointmode validates the legacy instance option for automatic Live reception.
package checkpointmode

import (
	"fmt"
	"log"

	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

// Normalize validates without logging during preflight and capture.
func Normalize(enabled bool, mode string) (string, error) {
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

// ForInstance is called once at runtime startup. All later Live sources,
// including BindDisk, use the resolved value without repeating the warning.
func ForInstance(enabled bool, legacy string) (string, error) {
	mode, err := Normalize(enabled, legacy)
	if err == nil && legacy != "" {
		log.Printf("--checkpoint-mode / CheckpointMode=%s is deprecated. New checkpoint E/S descriptors always use local with crypto.local policy. The legacy option only selects automatic Live reception, including BindDisk.", legacy)
	}
	return mode, err
}
