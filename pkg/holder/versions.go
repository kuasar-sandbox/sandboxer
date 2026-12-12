package holder

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"golang.org/x/sys/unix"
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
			return s.classifyVersionBusy(v, err)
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
		if closeErr := store.Close(); closeErr != nil {
			return errors.Join(err, closeErr)
		}
		if err != nil {
			return s.classifyVersionBusy(v, err)
		}
	}
	return nil
}

// ErrVersionBusy denotes physical cleanup deferred by a verified live saver of
// this same shared DIFF. Logical deletion remains durable and must be retried.
var ErrVersionBusy = errors.New("holder: shared version has an active saver")

func (s *Store) activeVersionSaver(v VersionOutput) (bool, error) {
	records, err := s.Records()
	if err != nil {
		return false, err
	}
	for _, r := range records {
		if r.Origin.Kind != "memfd" || r.Complete || r.Deleting || r.Deleted || r.Provider == nil || r.Provider.Peer == nil {
			continue
		}
		same := false
		for _, output := range r.Versions {
			same = same || (output.Path == v.Path && output.DiffID == v.DiffID)
		}
		if !same {
			continue
		}
		alive, err := r.Provider.Peer.Alive()
		if err != nil {
			return false, err
		}
		if !alive {
			continue
		}
		writer, err := lockFile(filepath.Join(s.records, s.key(r.ID)+".writer"), unix.LOCK_EX|unix.LOCK_NB)
		if errors.Is(err, unix.EWOULDBLOCK) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if err = writer.Close(); err != nil {
			return false, err
		}
	}
	return false, nil
}
func (s *Store) classifyVersionBusy(v VersionOutput, err error) error {
	if !errors.Is(err, diffstore.ErrBusy) {
		return err
	}
	active, checkErr := s.activeVersionSaver(v)
	if checkErr != nil {
		return errors.Join(err, checkErr)
	}
	if active {
		return errors.Join(ErrVersionBusy, err)
	}
	return err
}
