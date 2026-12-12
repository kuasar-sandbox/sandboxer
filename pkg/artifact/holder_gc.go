package artifact

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
)

type holderDeletion struct {
	store *holder.Store
	id    string
}

// planHolderDeletion runs under the existing complete source-graph fence.
// Reader exclusion is per object, so an unrelated B never prevents deleting A.
func planHolderDeletion(directory string, k *checkpointKeep) ([]holderDeletion, bool, error) {
	directories := map[string]bool{directory: true}
	// A canceled attachment may have created its task records before its
	// authenticated bindings were imported. These directories are local
	// operation workspaces, and only recorded object-owned outputs are removed.
	bindRoot := filepath.Join(directory, ".live", "binds")
	for _, path := range []string{filepath.Join(directory, ".live"), bindRoot} {
		info, err := os.Lstat(path)
		if os.IsNotExist(err) {
			break
		}
		if err != nil {
			return nil, false, err
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, false, holder.ErrConflict
		}
	}
	entries, err := os.ReadDir(bindRoot)
	if err != nil && !os.IsNotExist(err) {
		return nil, false, err
	}
	for _, entry := range entries {
		if entry.Type()&os.ModeSymlink != 0 {
			return nil, false, holder.ErrConflict
		}
		if entry.IsDir() {
			directories[filepath.Join(bindRoot, entry.Name())] = true
		}
	}
	imports, err := readLiveImports(directory)
	if err != nil && !os.IsNotExist(err) {
		return nil, false, err
	}
	for _, item := range imports {
		rel, err := filepath.Rel(filepath.Join(directory, ".live", "binds"), item.Directory)
		if err == nil && rel != "." && filepath.Base(rel) == rel && !strings.HasPrefix(rel, "..") {
			directories[item.Directory] = true
		}
	}
	var ordered []string
	for dir := range directories {
		ordered = append(ordered, dir)
	}
	sort.Strings(ordered)
	var plans []holderDeletion
	busy := false
	for _, dir := range ordered {
		if _, err := os.Stat(filepath.Join(dir, ".holder")); os.IsNotExist(err) {
			continue
		} else if err != nil {
			return nil, false, err
		}
		store, err := holder.NewStore(dir)
		if err != nil {
			return nil, false, err
		}
		records, err := store.Records()
		if err != nil {
			return nil, false, err
		}
		for _, record := range records {
			if record.Deleted {
				continue
			}
			keep := k.liveEntries[dir][record.ID] || k.groupMembers[dir+"#"+record.ID]
			if record.Origin.Kind == "memfd" {
				capture, err := memorycheckpoint.ProjectObject(record)
				if err != nil {
					return nil, false, err
				}
				keep = keep || k.memoryVersions[memorycheckpoint.Reference{CheckpointID: capture.CheckpointID, MemoryID: capture.MemoryID}]
			}
			if keep {
				continue
			}
			if err = store.MarkDeleting(record.ID, false); errors.Is(err, holder.ErrInUse) {
				busy = true
				continue
			} else if err != nil {
				return nil, false, err
			}
			plans = append(plans, holderDeletion{store, record.ID})
		}
	}
	return plans, busy, nil
}

func executeHolderDeletion(ctx context.Context, plans []holderDeletion) error {
	var result, deferred error
	for _, plan := range plans {
		err := plan.store.ExecuteDeletion(ctx, plan.id)
		if errors.Is(err, holder.ErrVersionBusy) {
			deferred = errors.Join(deferred, err)
		} else {
			result = errors.Join(result, err)
		}
	}
	if result != nil {
		return result // A deferred task must never hide another task's real error.
	}
	if deferred != nil {
		return errors.Join(ErrCheckpointMemoryReadersBusy, deferred)
	}
	return nil
}

// CleanupHolderTasks uses the same complete retained graph and object deletion
// protocol as checkpoint GC, without collecting unrelated checkpoint files.
// The caller holds its external source registry fence until this returns.
func (s *ProcessStorage) CleanupHolderTasks(ctx context.Context, c Checkpoint) error {
	c, dir, err := normalizeCheckpoint(c)
	if err != nil {
		return err
	}
	guard, err := LockCheckpointSources(ctx, dir)
	if err != nil {
		return err
	}
	k, err := s.checkpointKeepPlan(ctx, c)
	if err != nil {
		return errors.Join(err, guard.Close())
	}
	plans, busy, err := planHolderDeletion(dir, k)
	err = errors.Join(err, guard.Close())
	if err != nil {
		return err
	}
	err = executeHolderDeletion(ctx, plans)
	if busy && err == nil {
		err = ErrCheckpointMemoryReadersBusy
	}
	return err
}
