package artifact

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
)

// cleanupMemoryVersions shares the saver directory lock. A busy saver keeps its
// reservation and partially updated root; it will be revisited by later cleanup.
// Reader pins may outlive withdrawn names. GC's persisted cursor is retried even
// after the corresponding Holder tombstone has forgotten its output reservation.
func cleanupMemoryVersions(ctx context.Context, directory string) (retErr error) {
	memoryDir := filepath.Join(directory, "memory")
	if _, err := os.Stat(filepath.Join(memoryDir, "diffs")); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	owner, err := diffstore.LockExistingDirectory(memoryDir)
	if errors.Is(err, diffstore.ErrBusy) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, owner.Close()) }()
	records, err := holder.NewStore(directory)
	if err != nil {
		return err
	}
	list, err := records.Records()
	if err != nil {
		return err
	}
	keep := map[string]map[string]bool{}
	active := map[string]bool{}
	for _, r := range list {
		if r.Deleted {
			continue
		}
		for _, v := range r.Versions {
			if v.Path != filepath.Join("memory", "diffs", v.DiffID+".diff") {
				continue
			}
			active[v.DiffID] = true
			if r.Complete && !r.Deleting {
				version, err := memorycheckpoint.ReadVersion(r)
				if err != nil || version == nil {
					return errors.Join(holder.ErrConflict, err)
				}
				if keep[v.DiffID] == nil {
					keep[v.DiffID] = map[string]bool{}
				}
				keep[v.DiffID][v.CheckpointID] = true
			}
		}
	}
	entries, err := os.ReadDir(filepath.Join(memoryDir, "diffs"))
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err = ctx.Err(); err != nil {
			return err
		}
		if !strings.HasSuffix(entry.Name(), ".diff") {
			continue
		}
		if !entry.Type().IsRegular() {
			return holder.ErrConflict
		}
		id := strings.TrimSuffix(entry.Name(), ".diff")
		path, err := checkpointDiffPath(memoryDir, id)
		if err != nil {
			return err
		}
		store, err := diffstore.OpenMetadata(path)
		if err != nil {
			return err
		}
		if store.Info().DiffID != id {
			return errors.Join(holder.ErrConflict, store.Close())
		}
		if !active[id] {
			err = store.Retire(ctx)
			if errors.Is(err, diffstore.ErrBusy) {
				err = nil
			}
		} else {
			for name := range keep[id] {
				names, readErr := store.ListCheckpoints(ctx)
				if readErr != nil {
					err = readErr
					break
				}
				found := false
				for _, n := range names {
					found = found || n == name
				}
				if !found {
					err = holder.ErrUnavailable
					break
				}
			}
			// Bounded transactions, yielding the store gate after each batch. Stop at
			// live readers instead of holding the source lock waiting for their exit.
			for err == nil {
				result, gcErr := store.GC(ctx, diffstore.MaxBatchPages)
				if gcErr != nil {
					err = gcErr
					break
				}
				if result.State != diffstore.More {
					break
				}
			}
		}
		if err = errors.Join(err, store.Close()); err != nil {
			return err
		}
	}
	return nil
}

// MaintainMemoryVersions continues already-authorized physical deletion and GC
// while a successor runs. It never creates deletion intents from stale roots.
// The source fence and fresh records exclude revived or concurrently changed
// identities; live writers remain responsible for their own pending output.
func MaintainMemoryVersions(ctx context.Context, directory string) (retErr error) {
	if _, err := os.Stat(filepath.Join(directory, "memory", "diffs")); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	guard, err := LockCheckpointSources(ctx, directory)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, guard.Close()) }()
	records, err := holder.NewStore(directory)
	if err != nil {
		return err
	}
	list, err := records.Records()
	if err != nil {
		return err
	}
	for _, r := range list {
		if !r.Deleting || r.Deleted || len(r.Versions) == 0 {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		err := records.RecoverDeletion(r.ID, records.CleanupOwned)
		if err != nil && !errors.Is(err, holder.ErrInUse) && !errors.Is(err, holder.ErrVersionBusy) {
			return err
		}
	}
	return cleanupMemoryVersions(ctx, directory)
}
