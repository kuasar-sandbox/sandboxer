package holder

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
)

// VersionOutput reserves one named result in a shared DIFF before any writes.
// It grants cleanup of this name, never ownership of the shared file.
type VersionOutput struct {
	Path         string `json:"path"`
	DiffID       string `json:"diff_id"`
	CheckpointID string `json:"checkpoint_id"`
}

func (v VersionOutput) validate() error {
	if !safeRelative(v.Path) || filepath.Ext(v.Path) != ".diff" || v.DiffID == "" || v.CheckpointID == "" {
		return ErrProtocol
	}
	return nil
}

func (s *Store) ReserveVersion(id, owner string, v VersionOutput) error {
	if err := v.validate(); err != nil {
		return err
	}
	return s.Update(id, owner, func(r *Record) error {
		for _, old := range r.Versions {
			if old == v {
				return nil
			}
			if old.CheckpointID == v.CheckpointID {
				return ErrConflict
			}
		}
		if r.Complete {
			return ErrConflict
		}
		r.Versions = append(r.Versions, v)
		return nil
	})
}

func (s *Store) cleanupVersions(r Record) error {
	for _, v := range r.Versions {
		if err := v.validate(); err != nil {
			return err
		}
		path := filepath.Join(s.Directory, v.Path)
		info, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return ErrConflict
		}
		store, err := diffstore.OpenMetadata(path)
		if err != nil {
			return err
		}
		if store.Info().DiffID != v.DiffID {
			return errors.Join(ErrConflict, store.Close())
		}
		err = store.DeleteCheckpoint(context.Background(), v.CheckpointID)
		if errors.Is(err, diffstore.ErrNotExist) {
			err = nil
		}
		// GC is bounded. A fixed reader can keep the blocks after the name
		// is withdrawn; later maintenance resumes the persisted cursor.
		if err == nil {
			_, err = store.GC(context.Background(), 256)
		}
		if err = errors.Join(err, store.Close()); err != nil {
			return err
		}
	}
	return nil
}
