package artifact

import (
	"context"
	"errors"
	"maps"
	"strings"

	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

func (k *checkpointKeep) retainGroup(ctx context.Context, directory, sid string, cp *sandboxfile.Checkpoint) error {
	if cp.Holder == "" {
		return nil
	}
	key := directory + "#" + cp.Holder
	if k.groups == nil {
		k.groups = map[string]bool{}
	}
	if k.groupActive[key] {
		return errors.New("checkpoint group dependency cycle")
	}
	if k.groups[key] {
		return nil
	}
	g, _, err := checkpoint.Read(directory, cp.Holder)
	if err != nil {
		return err
	}
	if g.Generation != cp.Generation || g.CheckpointID != cp.CheckpointID {
		return holder.ErrConflict
	}
	if k.groupActive == nil {
		k.groupActive = map[string]bool{}
	}
	k.groupActive[key] = true
	defer delete(k.groupActive, key)
	if k.groupMembers == nil {
		k.groupMembers = map[string]bool{}
	}
	k.groupMembers[key] = true
	store, err := holder.NewStore(directory)
	if err != nil {
		return err
	}
	complete := true
	for _, d := range g.Disks {
		k.groupMembers[directory+"#"+d.ID] = true
		r, err := store.Read(d.ID)
		if err != nil {
			return err
		}
		if r.Deleting || r.Deleted {
			return holder.ErrUnavailable
		}
		if !r.Complete {
			complete = false
			if directory == k.directory {
				if k.pendingDiffs == nil {
					k.pendingDiffs = map[string]bool{}
				}
				k.pendingDiffs[d.Info.DiffID] = true
			}
		} else if _, err = g.ReadVersion(d, r); err != nil {
			return err
		}
	}
	if g.Memory != nil {
		k.groupMembers[directory+"#"+g.Memory.ID] = true
		r, err := store.Read(g.Memory.ID)
		if err != nil {
			return err
		}
		if r.Deleting || r.Deleted {
			return holder.ErrUnavailable
		}
		complete = complete && r.Complete
		if err = k.retainMemoryRoot(ctx, g.SnapshotRef, publishScope{relativeDir: directory, fetcher: k.p.storage.Fetcher()}); err != nil {
			return err
		}
	}
	if !complete {
		k.pendingGroups = true
		aliases := maps.Clone(k.aliases)
		defer func() { k.aliases = aliases }()
		for _, parent := range g.Parents {
			// Capture parents use fully resolved local locators, so their meaning does
			// not depend on the directory from which a maintenance command is issued.
			if err = k.plan(ctx, Checkpoint{Directory: directory, SandboxID: sid, SandboxRef: parent.SandboxRef, SnapshotRef: parent.SnapshotRef}); err != nil {
				return err
			}
		}
	}
	k.groups[key] = true
	return nil
}

func (k *checkpointKeep) pendingCaptureHolder(ctx context.Context, directory, sid string) (bool, error) {
	if len(k.pendingDiffs) == 0 {
		return false, nil
	}
	found := false
	for key := range k.groups {
		at := strings.LastIndexByte(key, '#')
		if at < 0 || key[:at] != directory {
			continue
		}
		g, r, err := checkpoint.Read(directory, key[at+1:])
		if err != nil {
			return false, err
		}
		if g.Capture.Run.SandboxID != sid {
			return false, holder.ErrConflict
		}
		state, err := g.State(directory)
		if err != nil {
			return false, err
		}
		if state.DisksLocal {
			continue
		}
		if !r.ExecutionRetired || !state.Readable {
			return false, holder.ErrUnavailable
		}
		store, err := holder.NewStore(directory)
		if err != nil {
			return false, err
		}
		ids := []string{}
		pid := 0
		for _, d := range g.Disks {
			member, err := store.Read(d.ID)
			if err != nil {
				return false, err
			}
			ids = append(ids, d.ID)
			if !member.Complete {
				if member.Provider == nil || member.Provider.Peer == nil {
					return false, holder.ErrUnavailable
				}
				if pid != 0 && pid != member.Provider.Peer.PID {
					return false, holder.ErrConflict
				}
				pid = member.Provider.Peer.PID
			}
		}
		if _, err = holder.RecoverReady(ctx, store, ids, pid); err != nil {
			return false, err
		}
		found = true
	}
	return found, nil
}
