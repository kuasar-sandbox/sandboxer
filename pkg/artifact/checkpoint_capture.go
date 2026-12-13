package artifact

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
)

// readGroupCapture projects whole-capture evidence. Memory readiness alone never
// makes a group usable, and a disk-only capture carries no fictitious MemoryID.
func (access *ProcessStorage) readGroupCapture(ctx context.Context, directory string, producer CurrentRun, id string, attempt []string) (*CaptureRecord, error) {
	if _, err := os.Stat(filepath.Join(directory, ".holder")); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	store, err := holder.NewStore(directory)
	if err != nil {
		return nil, err
	}
	records, err := store.Records()
	if err != nil {
		return nil, err
	}
	var found *CaptureRecord
	for _, record := range records {
		if record.Origin.Kind != "checkpoint" {
			continue
		}
		g, r, err := checkpoint.ReadRecord(directory, record.ID)
		if err != nil {
			return nil, err
		}
		if g.CheckpointID != id || g.Capture.Run.SandboxID != producer.SandboxID || g.Capture.Run.InstanceID != producer.InstanceID || g.Capture.Run.RunID != producer.RunID {
			continue
		}
		if len(attempt) > 1 {
			return nil, holder.ErrProtocol
		}
		if len(attempt) == 1 && attempt[0] != g.ID && (g.Memory == nil || g.Memory.ID != attempt[0]) {
			continue
		}
		if found != nil {
			return nil, errors.New("ambiguous checkpoint group for exact producer")
		}
		c := &CaptureRecord{Version: memorycheckpoint.ObjectCaptureVersion, GroupID: g.ID, Producer: g.Capture.Run, CheckpointID: g.CheckpointID, HostOperationID: g.Capture.OperationID,
			SandboxRef: g.SandboxRef, SnapshotRef: g.SnapshotRef, Committed: true, RuntimeRetired: r.ExecutionRetired, Deleted: r.Deleted || r.Deleting, RuntimeClientID: g.RuntimeClientID}
		if g.Memory != nil {
			c.MemoryID = g.Memory.ID
			c.Epoch = 1
		}
		if !c.Deleted {
			alive, err := g.Producer.Alive()
			if err != nil {
				return nil, err
			}
			pendingWriter := false
			if c.RuntimeRetired || !alive {
				for _, d := range g.Disks {
					err := store.RecoverCompletion(d.ID, func(r holder.Record) error {
						_, err := access.recoverCheckpointDisk(ctx, directory, g, d, r)
						return err
					})
					if errors.Is(err, holder.ErrInUse) {
						pendingWriter = true
						continue
					}
					if errors.Is(err, os.ErrNotExist) {
						continue
					}
					if err != nil {
						return nil, err
					}
				}
				if g.Memory != nil {
					_, err := access.recoverMemoryCompletion(ctx, directory, *g.Memory)
					if errors.Is(err, holder.ErrInUse) {
						pendingWriter = true
					} else if err != nil && !errors.Is(err, os.ErrNotExist) {
						return nil, err
					}
				}
			}
			state, err := g.State(directory)
			if err != nil {
				return nil, err
			}
			if !state.Readable && pendingWriter {
				// A competing verifier holds the same claim as a saver. A busy
				// claim proves neither readable content nor loss; callers must retry
				// this exact capture before committing a paused source.
				return nil, holder.ErrInUse
			}
			c.FileReady = state.AllLocal
			if state.SaveError != nil {
				c.SaveError = state.SaveError.Error()
			}
			c.SourceUnavailable = !state.Readable && (c.RuntimeRetired || !alive)
			for _, d := range g.Disks {
				member, err := store.Read(d.ID)
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				if err != nil {
					return nil, err
				}
				if member.Complete {
					if _, err = g.ReadVersion(d, member); err != nil {
						return nil, err
					}
				}
			}
			if g.Memory != nil {
				member, err := store.Read(g.Memory.ID)
				if errors.Is(err, os.ErrNotExist) {
					// Preserve the immutable identity while EnsureMembers is pending.
					found = c
					continue
				}
				if err != nil {
					return nil, err
				}
				memory, err := memorycheckpoint.ProjectObject(member)
				if err != nil {
					return nil, err
				}
				c.RuntimeClientID, c.HolderClientID = memory.RuntimeClientID, memory.HolderClientID
				if memory.SaveError != "" {
					if c.SaveError != "" {
						c.SaveError += "\n"
					}
					c.SaveError += "checkpoint memory " + g.Memory.ID + " save: " + memory.SaveError
				}
			}
		}
		found = c
	}
	return found, nil
}
