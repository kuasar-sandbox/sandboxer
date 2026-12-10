package memorycheckpoint

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
)

// ObjectCaptureVersion is a read projection of the unified content record.
// RAMReleased is deliberately never inferred here; only the CID ledger can
// establish resource settlement. RuntimeRetired is solely the execution fence.
const ObjectCaptureVersion = 4

func ProjectObject(r holder.Record) (*CaptureRecord, error) {
	var f FrozenObject
	if r.Origin.Kind != "memfd" || json.Unmarshal(r.Origin.Descriptor, &f) != nil || f.Validate() != nil || f.Descriptor.MemoryID != r.ID {
		return nil, holder.ErrConflict
	}
	c := &CaptureRecord{Version: ObjectCaptureVersion, Producer: f.Capture.Run, HostOperationID: f.Capture.OperationID,
		CheckpointID: f.Descriptor.CheckpointID, MemoryID: r.ID, Epoch: 1, SnapshotRef: f.SnapshotRef, SandboxRef: f.SandboxRef,
		Committed: true, RuntimeRetired: r.ExecutionRetired, Deleted: r.Deleting || r.Deleted, FileReady: r.Complete, PayloadRef: r.LocalRef, SaveError: r.Error,
		RuntimeClientID: f.SourceClientID, HolderClientID: r.Owner}
	if r.Provider != nil && r.Provider.Peer != nil {
		alive, err := r.Provider.Peer.Alive()
		if err == nil {
			c.SourceUnavailable = !alive
		}
	} else if !r.Complete {
		alive, err := f.Producer.Alive()
		if err == nil {
			c.SourceUnavailable = !alive
		}
	}
	return c, nil
}

func ListObjectCaptures(directory string) ([]CaptureRecord, error) {
	if _, err := os.Stat(filepath.Join(directory, ".holder")); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	s, err := holder.NewStore(directory)
	if err != nil {
		return nil, err
	}
	records, err := s.Records()
	if err != nil {
		return nil, err
	}
	var out []CaptureRecord
	for _, r := range records {
		if r.Origin.Kind != "memfd" {
			continue
		}
		c, err := ProjectObject(r)
		if err != nil {
			return nil, err
		}
		out = append(out, *c)
	}
	return out, nil
}

func ListRecords(directory string) ([]CaptureRecord, error) {
	old, err := listLegacyRecords(directory)
	if err != nil {
		return nil, err
	}
	current, err := ListObjectCaptures(directory)
	return append(old, current...), err
}

func ReadRecord(directory, checkpointID string, memoryID ...string) (*CaptureRecord, error) {
	if !validCheckpointID(checkpointID) || len(memoryID) > 1 || len(memoryID) == 1 && !validID(memoryID[0]) {
		return nil, holder.ErrProtocol
	}
	if len(memoryID) == 1 {
		if _, err := os.Stat(filepath.Join(directory, ".holder")); err == nil {
			s, err := holder.NewStore(directory)
			if err != nil {
				return nil, err
			}
			r, err := s.Read(memoryID[0])
			if err == nil {
				c, err := ProjectObject(r)
				if err != nil {
					return nil, err
				}
				if c.CheckpointID != checkpointID {
					return nil, holder.ErrConflict
				}
				return c, nil
			}
			if !os.IsNotExist(err) {
				return nil, err
			}
		}
	} else {
		records, err := ListObjectCaptures(directory)
		if err != nil {
			return nil, err
		}
		var found *CaptureRecord
		for _, c := range records {
			if c.CheckpointID != checkpointID || c.Deleted {
				continue
			}
			if found != nil {
				return nil, errors.New("checkpoint name is ambiguous; supply the exact MemoryID")
			}
			copy := c
			found = &copy
		}
		if found != nil {
			return found, nil
		}
	}
	return readLegacyRecord(directory, checkpointID, memoryID...)
}
