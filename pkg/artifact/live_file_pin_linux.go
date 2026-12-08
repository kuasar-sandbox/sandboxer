package artifact

import (
	"errors"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"

	"golang.org/x/sys/unix"
)

// A read lease excludes noncooperating writers, including writers already open
// when the lease is requested. A chmod/read-only open alone is not a freeze.
// Kernel lease breaks invalidate the source before releasing the lease; readers
// check the state both before and after I/O and never return changed bytes.
type liveFilePin struct {
	file  *os.File
	stale atomic.Bool
}

var liveFilePins = struct {
	sync.Mutex
	once  sync.Once
	files map[*liveFilePin]struct{}
}{files: make(map[*liveFilePin]struct{})}

func pinLiveFile(path string) (*liveFilePin, error) {
	liveFilePins.once.Do(func() {
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGIO)
		go func() {
			for range ch {
				liveFilePins.Lock()
				for p := range liveFilePins.files {
					state, err := unix.FcntlInt(p.file.Fd(), unix.F_GETLEASE, 0)
					if err != nil || state != unix.F_RDLCK {
						p.stale.Store(true)
						_ = p.file.Close()
						delete(liveFilePins.files, p)
					}
				}
				liveFilePins.Unlock()
			}
		}()
	})
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	p := &liveFilePin{file: os.NewFile(uintptr(fd), path)}
	info, err := p.file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		p.file.Close()
		return nil, errors.Join(errors.New("Live source must be a frozen regular file"), err)
	}
	liveFilePins.Lock()
	defer liveFilePins.Unlock()
	if _, err = unix.FcntlInt(p.file.Fd(), unix.F_SETOWN, os.Getpid()); err == nil {
		_, err = unix.FcntlInt(p.file.Fd(), unix.F_SETLEASE, unix.F_RDLCK)
	}
	if err != nil {
		p.file.Close()
		return nil, fmt.Errorf("Live source %s cannot retain an immutable read lease: %w", path, err)
	}
	liveFilePins.files[p] = struct{}{}
	return p, nil
}

func (p *liveFilePin) check() error {
	if p != nil && p.stale.Load() {
		return errors.New("Live frozen file changed (STALE)")
	}
	return nil
}

func (p *liveFilePin) Close() error {
	liveFilePins.Lock()
	defer liveFilePins.Unlock()
	if _, ok := liveFilePins.files[p]; !ok {
		return nil
	}
	p.stale.Store(true)
	delete(liveFilePins.files, p)
	return p.file.Close()
}
