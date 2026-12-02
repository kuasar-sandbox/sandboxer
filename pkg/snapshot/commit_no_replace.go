package snapshot

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"golang.org/x/sys/unix"
)

// renameNoReplace and linkNoReplace are seams for tests: production always
// uses the raw syscalls.
var (
	renameNoReplace = unix.Renameat2
	linkNoReplace   = unix.Link
)

// commitFallbackNotice limits the compatibility log to one line per process so
// weak-filesystem output directories remain visible in diagnostics without
// spamming every artifact commit.
var commitFallbackNotice sync.Once

// renameFlagUnsupported reports whether err means the filesystem cannot
// express RENAME_NOREPLACE. The kernel returns EINVAL from filesystems without
// renameat2 flag support (NFSv3, SFS Turbo, ...); legacy kernels and some
// network filesystems report ENOSYS or EOPNOTSUPP instead.
func renameFlagUnsupported(err error) bool {
	return errors.Is(err, unix.EINVAL) ||
		errors.Is(err, unix.ENOSYS) ||
		errors.Is(err, unix.EOPNOTSUPP)
}

// commitNoReplace atomically publishes tmp as final without replacing an
// existing path, so a committed name is always a complete artifact.
// renameat2(RENAME_NOREPLACE) is the O(1) path on local filesystems. When the
// filesystem cannot express the flag, the fallback commits with link(2):
// link is atomic, fails with EEXIST for an existing final, and the temporary
// file is fully written and closed before the call, so the linked name can
// never expose partial content. This keeps the no-replace contract, the
// EEXIST-driven reuse validation in the callers, and concurrent commit
// consistency on shared filesystems that reject renameat2 flags (#65, #155,
// #506). A plain lstat+rename fallback would race a concurrent winner and
// overwrite it, which is why link is used instead.
//
// The returned error is exactly unix.EEXIST when final already exists, so
// callers keep their bare-errno comparison. Any other failure preserves both
// the renameat2 and the link errno for diagnosis.
func commitNoReplace(logf func(string, ...any), tmp, final string) error {
	err := renameNoReplace(unix.AT_FDCWD, tmp, unix.AT_FDCWD, final, unix.RENAME_NOREPLACE)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, unix.EEXIST):
		return err
	case !renameFlagUnsupported(err):
		return err
	}
	commitFallbackNotice.Do(func() {
		if logf != nil {
			logf("commit: renameat2(RENAME_NOREPLACE) unsupported in %s (%v); using link fallback",
				filepath.Dir(final), err)
		}
	})
	linkErr := linkNoReplace(tmp, final)
	switch {
	case linkErr == nil:
	case errors.Is(linkErr, unix.EEXIST):
		return unix.EEXIST
	default:
		return fmt.Errorf("renameat2: %w; link fallback: %w", err, linkErr)
	}
	// The commit succeeded; dropping the temporary name cannot affect the
	// linked final. A failure here leaves an owned temporary behind that the
	// next EEXIST reuse pass removes.
	if removeErr := os.Remove(tmp); removeErr != nil && !os.IsNotExist(removeErr) {
		return fmt.Errorf("remove committed temporary %s: %w", tmp, removeErr)
	}
	return nil
}
