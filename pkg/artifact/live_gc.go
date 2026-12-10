package artifact

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"golang.org/x/sys/unix"
)

// cleanupLiveCheckpoint runs inside the existing checkpoint source guard and
// exclusive reader pin. Only exact receiving records owned by this checkpoint
// are candidates. Imported external owners and unrecorded files are untouched.
// Active receivers/holder readers defer collection through their existing pins.
// Releasing Runtime ownership cancels unfinished reception after its borrows
// drain; collection never cancels work belonging to another live consumer.
func (s *ProcessStorage) cleanupLiveCheckpoint(ctx context.Context, directory, owner string, keep map[string]map[string]bool) error {
	imports, err := readLiveImports(directory)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	directories := map[string]string{directory: ""}
	for _, item := range imports {
		rel, err := filepath.Rel(filepath.Join(directory, ".live", "binds"), item.Directory)
		if err == nil && rel != "." && filepath.Base(rel) == rel && !strings.HasPrefix(rel, "..") {
			if generation, exists := directories[item.Directory]; exists && generation != item.Generation {
				return errors.New("Live collection import generation conflict")
			}
			directories[item.Directory] = item.Generation
		}
	}
	var ordered []string
	for dir := range directories {
		ordered = append(ordered, dir)
	}
	sort.Strings(ordered)
	type candidate struct {
		directory string
		record    liveOwnerRecord
		files     map[string]bool
		fd        int
	}
	var plans []candidate
	var handles []*os.File
	defer func() {
		for i := len(handles) - 1; i >= 0; i-- {
			handles[i].Close()
		}
	}()
	keyFn := s.CustomerKeyFunc()
	for _, dir := range ordered {
		if err := ctx.Err(); err != nil {
			return err
		}
		record, err := readLiveOwnerRecord(dir)
		if os.IsNotExist(err) && dir == directory {
			continue
		}
		if err != nil {
			return err
		}
		if record.Version == 2 {
			continue
		} // unified objects were collected by the per-object plan
		if record.Owner != owner || (directories[dir] != "" && record.Generation != directories[dir]) {
			return errors.New("Live collection owner or generation mismatch")
		}
		if keyFn == nil {
			return errors.New("Live collection requires customer key")
		}
		key, err := keyFn()
		if err != nil {
			return err
		}
		keyID := liveKeyID(key)
		clear(key[:])
		if keyID != record.KeyID {
			return errors.New("Live collection customer key mismatch")
		}
		private := filepath.Join(dir, ".live")
		physical, err := filepath.EvalSymlinks(private)
		if err != nil || physical != private {
			return errors.Join(errors.New("Live collection directory changed"), err)
		}
		fd, err := unix.Open(private, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return err
		}
		handles = append(handles, os.NewFile(uintptr(fd), private))
		lockFD, err := unix.Openat(fd, "owner.lock", unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return err
		}
		handles = append(handles, os.NewFile(uintptr(lockFD), "Live collection owner"))
		if err := unix.Flock(lockFD, unix.LOCK_EX|unix.LOCK_NB); err != nil {
			return fmt.Errorf("%w: Live owner: %w", ErrCheckpointMemoryReadersBusy, err)
		}
		if dir != directory {
			pinFD, err := unix.Open(filepath.Join(dir, ".memory-readers.lock"), unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
			if err != nil {
				return err
			}
			handles = append(handles, os.NewFile(uintptr(pinFD), "Live collection readers"))
			if err := unix.Flock(pinFD, unix.LOCK_EX|unix.LOCK_NB); err != nil {
				return fmt.Errorf("%w: Live readers: %w", ErrCheckpointMemoryReadersBusy, err)
			}
		}
		// Re-read after excluding all owners/readers. Validate every recorded
		// carrier before changing any record or removing any name.
		previous := record
		record, err = readLiveOwnerRecord(dir)
		if err != nil {
			return err
		}
		if record.Owner != previous.Owner || record.Generation != previous.Generation || record.KeyID != previous.KeyID {
			return errors.New("Live collection identity changed under lock")
		}
		files, retained := map[string]bool{}, map[string]bool{}
		for id, entry := range record.Entries {
			if entry.Received == nil {
				continue
			}
			ref, err := manifest.ParseRef(entry.Received.LocalRef)
			if err != nil || ref.Scheme != manifest.RefSchemeFile || ref.Location != "" || ref.Path == "" || filepath.Base(ref.Path) != ref.Path || ref.Path == "." || ref.Path == ".." {
				return errors.New("Live collection carrier is outside its private directory")
			}
			var st unix.Stat_t
			if err := unix.Fstatat(fd, ref.Path, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				if !errors.Is(err, unix.ENOENT) || keep[dir][id] {
					return err
				}
			} else if st.Mode&unix.S_IFMT != unix.S_IFREG {
				return errors.New("Live collection carrier is not regular")
			}
			if keep[dir][id] {
				retained[ref.Path] = true
			} else {
				files[ref.Path] = true
			}
		}
		for name := range retained {
			delete(files, name)
		}
		plans = append(plans, candidate{dir, record, files, fd})
	}
	for _, plan := range plans {
		if err := ctx.Err(); err != nil {
			return err
		}
		for id, entry := range plan.record.Entries {
			if !keep[plan.directory][id] {
				entry.Released = true
			}
		}
		// Retain tombstones so a stale locator cannot silently restart reception.
		if err := writeLiveMetadata(fmt.Sprintf("/proc/self/fd/%d", plan.fd), "bindings.json", plan.record); err != nil {
			return err
		}
		for name := range plan.files {
			if err := unix.Unlinkat(plan.fd, name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
				return err
			}
		}
	}
	return nil
}
