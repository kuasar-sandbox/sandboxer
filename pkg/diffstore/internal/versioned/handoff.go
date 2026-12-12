package versioned

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

var ErrFrozenWriter = errors.New("diffstore: writer frozen for checkpoint handoff")

func duplicateFile(file *os.File) (*os.File, error) {
	if file == nil {
		return nil, os.ErrInvalid
	}
	fd, err := unix.FcntlInt(file.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), file.Name()), nil
}

// FreezeWriter joins maintenance and fences this handle before handing out
// duplicates of the existing open descriptions. The OFD writer lock stays held
// throughout exec and ACK loss. Only ThawWriter (before capture commit) or Close
// may follow on the old handle.
func (s *Store) FreezeWriter(ctx context.Context) (*os.File, *os.File, error) {
	if err := WaitInitialized(s, ctx); err != nil {
		return nil, nil, err
	}
	s.mu.Lock()
	if err := s.healthy(ctx); err != nil {
		s.mu.Unlock()
		return nil, nil, err
	}
	data, err := duplicateFile(s.file)
	if err != nil {
		s.mu.Unlock()
		return nil, nil, err
	}
	lock, err := duplicateFile(s.lock)
	if err != nil {
		s.mu.Unlock()
		data.Close()
		return nil, nil, err
	}
	s.frozenFlag.Store(true)
	if s.stop != nil && !s.gcPaused {
		close(s.stop)
	}
	s.gcPaused = true
	done := s.done
	s.mu.Unlock()
	if done != nil {
		<-done
	}
	return data, lock, nil
}

func (s *Store) ThawWriter() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return os.ErrClosed
	}
	if !s.frozenFlag.Load() {
		return nil
	}
	if s.fatal != nil {
		return s.fatal
	}
	s.frozenFlag.Store(false)
	if !s.metadataOnly {
		s.gcPaused = false
		s.startGC()
	}
	return nil
}

func verifyInheritedFile(file *os.File, path string, direct bool) error {
	if file == nil {
		return os.ErrInvalid
	}
	current, err := os.Lstat(path)
	if err != nil {
		return err
	}
	inherited, err := file.Stat()
	if err != nil {
		return err
	}
	if !current.Mode().IsRegular() || !os.SameFile(current, inherited) {
		return fmt.Errorf("diffstore: inherited file identity mismatch")
	}
	flags, err := unix.FcntlInt(file.Fd(), unix.F_GETFL, 0)
	if err != nil {
		return err
	}
	if flags&unix.O_ACCMODE != unix.O_RDWR || direct && flags&unix.O_DIRECT == 0 {
		return fmt.Errorf("diffstore: inherited writer flags mismatch")
	}
	return nil
}

// AdoptWriter duplicates explicitly inherited descriptors. It neither opens an
// unowned active data file nor releases/reacquires the writer's OFD lock.
func AdoptWriter(path string, data, lock *os.File, o Options) (*Store, error) {
	lockPath := path + ".lock"
	if o.LockPath != "" && o.LockPath != lockPath {
		return nil, fmt.Errorf("diffstore: inherited lock path mismatch")
	}
	if err := verifyInheritedFile(data, path, true); err != nil {
		return nil, err
	}
	if err := verifyInheritedFile(lock, lockPath, false); err != nil {
		return nil, err
	}
	d, err := duplicateFile(data)
	if err != nil {
		return nil, err
	}
	l, err := duplicateFile(lock)
	if err != nil {
		d.Close()
		return nil, err
	}
	if err = ofd(l, unix.F_WRLCK, ownerByte, false); err != nil {
		d.Close()
		l.Close()
		return nil, err
	}
	return openOwnedStore(d, l, lockPath, o, false)
}

func (o *DirectoryOwner) Duplicate() (*os.File, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return duplicateFile(o.file)
}

func AdoptDirectory(directory, identity string, file *os.File) (*DirectoryOwner, error) {
	abs, err := filepath.Abs(directory)
	if err != nil {
		return nil, err
	}
	abs, err = filepath.EvalSymlinks(abs)
	if err != nil {
		return nil, err
	}
	if err = verifyInheritedFile(file, filepath.Join(abs, "diffs", ".owner.lock"), false); err != nil {
		return nil, err
	}
	f, err := duplicateFile(file)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*DirectoryOwner, error) { f.Close(); return nil, err }
	if err = ofd(f, unix.F_WRLCK, ownerByte, false); err != nil {
		return fail(err)
	}
	var st unix.Stat_t
	if err = unix.Fstat(int(f.Fd()), &st); err != nil {
		return fail(err)
	}
	actual := fmt.Sprintf("%x:%x", st.Dev, st.Ino)
	if actual != identity {
		return fail(fmt.Errorf("diffstore: inherited directory identity mismatch"))
	}
	o := &DirectoryOwner{file: f, Directory: abs, Identity: actual}
	if err = o.Validate(); err != nil {
		return fail(err)
	}
	return o, nil
}

// FrozenCheckpointGeneration is fixed while the writer is handed off. Replay
// does not advance epochs; the next named checkpoint must use exactly this one.
func (s *Store) FrozenCheckpointGeneration() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || !s.frozenFlag.Load() {
		return 0, ErrFrozenWriter
	}
	return s.ctrl.Epoch, nil
}
