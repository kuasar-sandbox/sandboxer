package memorycheckpoint

import (
	"context"
	"errors"
	"fmt"
	"os"
)

var ErrMemoryLost = errors.New("checkpoint memory snapshot is lost")
var ErrMemoryUnavailable = errors.New("checkpoint memory producer exited before file publication")
var ErrLegacyActive = errors.New("memory checkpoint: legacy active responsibility must drain before matched upgrade")

type CaptureRecovery struct {
	Record         CaptureRecord
	ProducerExited bool
}

// RequireLegacyDrained never infers physical release from a dead PID or EOF.
// The old implementation must settle its responsibility before switching.
func RequireLegacyDrained(r CaptureRecord) error {
	if r.Version == ObjectCaptureVersion {
		return nil
	}
	if !r.RAMReleased && !r.Aborted {
		return ErrLegacyActive
	}
	return nil
}
func producerExited(id HolderIdentity) (bool, error) {
	start, state, err := processIdentityState(id.PID)
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("memory checkpoint: producer death unknown: %w", err)
	}
	return start != id.StartTime || state == 'Z' || state == 'X' || state == 'x', nil
}

// RecoverMemoryRelease is a read-only compatibility boundary. Unified Holder
// resources are recovered from CID accounts, independently of these records.
func RecoverMemoryRelease(ctx context.Context, path string, expected CaptureRecord) (CaptureRecovery, error) {
	out := CaptureRecovery{Record: expected}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	r, err := ReadCaptureRecord(path)
	if err != nil {
		return out, err
	}
	if !sameCaptureIdentity(*r, expected) {
		return out, errors.New("memory checkpoint: recovery identity changed")
	}
	out.Record = *r
	if err := RequireLegacyDrained(*r); err != nil {
		return out, err
	}
	out.ProducerExited, err = producerExited(r.Holder)
	return out, err
}
func ObservePreviousSave(ctx context.Context, dir string, r CaptureRecord) (CaptureRecovery, error) {
	path, err := RecordPath(dir, r.CheckpointID, r.MemoryID)
	if err != nil {
		return CaptureRecovery{}, err
	}
	return RecoverMemoryRelease(ctx, path, r)
}
