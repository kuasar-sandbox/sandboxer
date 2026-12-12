package artifact

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
)

type CaptureRecord = memorycheckpoint.CaptureRecord

// ReadCheckpointCapture reconciles exact local disk completions before a retired
// capture can be classified as lost. Active Holder claims remain authoritative.
func ReadCheckpointCapture(ctx context.Context, directory string, producer CurrentRun, checkpointID string, memoryID ...string) (*CaptureRecord, error) {
	access, err := NewProcessStorage(nil)
	if err != nil {
		return nil, err
	}
	defer access.Close()
	return access.ReadCheckpointCapture(ctx, directory, producer, checkpointID, memoryID...)
}

// ReadCheckpointCapture uses this storage owner's local encryption policy and
// tenant key when repairing exact disk completions.
func (s *ProcessStorage) ReadCheckpointCapture(ctx context.Context, directory string, producer CurrentRun, checkpointID string, memoryID ...string) (*CaptureRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if group, err := s.readGroupCapture(ctx, directory, producer, checkpointID, memoryID); err != nil || group != nil {
		return group, err
	}
	// A logical checkpoint name may be reused by later runs. Resolve new
	// objects using the complete producer identity rather than choosing latest.
	var r *CaptureRecord
	if len(memoryID) == 0 {
		records, err := memorycheckpoint.ListObjectCaptures(directory)
		if err != nil {
			return nil, err
		}
		for _, candidate := range records {
			if candidate.CheckpointID != checkpointID || candidate.Producer.SandboxID != producer.SandboxID || candidate.Producer.InstanceID != producer.InstanceID || candidate.Producer.RunID != producer.RunID {
				continue
			}
			if r != nil {
				return nil, errors.New("ambiguous capture for exact producer")
			}
			copy := candidate
			r = &copy
		}
		if r != nil {
			return r, nil
		}
	}
	r, err := memorycheckpoint.ReadRecord(directory, checkpointID, memoryID...)
	if errors.Is(err, os.ErrNotExist) {
		// Only this final lookup can prove absence. Errors reading a matched
		// group or its members above must never become an absent capture.
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if r.Producer.SandboxID != producer.SandboxID || r.Producer.InstanceID != producer.InstanceID || r.Producer.RunID != producer.RunID {
		return nil, fmt.Errorf("checkpoint capture producer identity mismatch")
	}
	return r, nil
}

func DiscardCheckpointCapture(ctx context.Context, directory string, producer CurrentRun, checkpointID string) (*CaptureRecord, error) {
	return memorycheckpoint.DiscardCapture(ctx, directory, memorycheckpoint.RunIdentity{SandboxID: producer.SandboxID, InstanceID: producer.InstanceID, RunID: producer.RunID}, checkpointID)
}
