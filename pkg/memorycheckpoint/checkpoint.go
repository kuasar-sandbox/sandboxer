package memorycheckpoint

import (
	"context"
	"errors"
	"sort"
)

var ErrDeleted = errors.New("memory checkpoint: version was deleted")

// Reference names one exact immutable version, never the newest attempt of a
// reused logical ID. A collection retry must retain these exact references.
type Reference struct {
	CheckpointID string `json:"checkpoint_id"`
	MemoryID     string `json:"memory_id"`
}

func (r Reference) Validate() error {
	if !validCheckpointID(r.CheckpointID) || !validID(r.MemoryID) {
		return errors.New("memory checkpoint: invalid version reference")
	}
	return nil
}

// ListCheckpoints is the business view, not the resource recovery inventory.
// An unavailable committed version remains visible for diagnosis. ListRecords
// continues to include revoked versions and all attempts for settlement.
func ListCheckpoints(directory string) ([]CaptureRecord, error) {
	records, err := ListRecords(directory)
	if err != nil {
		return nil, err
	}
	out := make([]CaptureRecord, 0, len(records))
	for _, r := range records {
		if r.Committed && !r.Aborted && !r.Deleted {
			out = append(out, r)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CheckpointID != out[j].CheckpointID {
			return out[i].CheckpointID < out[j].CheckpointID
		}
		return out[i].MemoryID < out[j].MemoryID
	})
	return out, nil
}

// DeleteCheckpoint revokes one backend version. Its caller must first prove
// that no durable source graph needs it and retain the source-mutation fence
// through this call. This low-level operation does not inspect external roots.
// Only drained legacy records use this compatibility operation. Unified objects
// use the authoritative Store deleting gate and cancellation core.
func DeleteCheckpoint(ctx context.Context, directory string, ref Reference) (retErr error) {
	if err := ref.Validate(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	pin, err := PinDirectory(directory)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, pin.Close()) }()
	r, err := ReadRecord(directory, ref.CheckpointID, ref.MemoryID)
	if err != nil {
		return err
	}
	if !r.Committed || r.Aborted {
		return errors.New("memory checkpoint: cannot delete uncommitted version")
	}
	if r.Deleted {
		return nil
	}
	if err := RequireLegacyDrained(*r); err != nil {
		return err
	}
	writer, err := openPreparationLock(directory, ref.CheckpointID, false)

	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, writer.Close()) }()
	latest, err := ReadRecord(directory, ref.CheckpointID, ref.MemoryID)
	if err != nil {
		return err
	}
	if !sameCaptureIdentity(*r, *latest) {
		return errors.New("memory checkpoint: delete generation changed")
	}
	path, err := RecordPath(directory, ref.CheckpointID, ref.MemoryID)
	if err != nil {
		return err
	}
	w := &RecordWriter{path: path, lock: writer, record: *latest, published: true}
	return w.Update(func(r *CaptureRecord) { r.Deleted = true })
}
