package memorycheckpoint

import (
	"context"
	"errors"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"golang.org/x/sys/unix"
	"io"
	"os"
	"path/filepath"
	"sync"
)

type OpenOptions struct {
	// SkipDirectoryPin requires the caller to retain its directory GC protection.
	SkipDirectoryPin bool
	Directory        string
	OpenFile         func(context.Context, string) (fetch.Stream, error)
	Local            holder.LocalOpener
}

// TopBacking normalizes a completed pre-Holder checkpoint at the read boundary.
// It owns only ordinary file readers: old active FD/token sessions cannot open.
type TopBacking struct {
	Map      *memory.CaptureView
	Reader   io.ReaderAt
	reader   *localReader
	pin      *os.File
	once     sync.Once
	closeErr error
}
type localReader struct {
	mu     sync.RWMutex
	file   fetch.Stream
	closed bool
}

// The payload file can use a different carrier from its descriptor and map.
// A new Snapshot envelope cannot reuse the file's exact manifest identity.
func (r *localReader) ArtifactCarrier() carrier.Info {
	return carrier.Info{Format: carrier.Of(r.file).Format}
}

func (r *localReader) ReadAt(p []byte, off int64) (int, error) {
	return r.ReadAtContext(context.Background(), p, off)
}
func (r *localReader) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("memory checkpoint: negative memory offset")
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return 0, os.ErrClosed
	}
	return r.file.ReadAt(ctx, p, uint64(off))
}
func (r *localReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	return r.file.Close()
}

// PinDirectory protects live readers from checkpoint cleanup. The stable lock
// inode is never replaced; an exclusive cleanup must fail while a reader lives.
func PinDirectory(directory string) (*os.File, error) {
	return lockDirectory(directory, unix.LOCK_SH, true)
}

func ExclusiveDirectory(directory string) (*os.File, error) {
	return lockDirectory(directory, unix.LOCK_EX, true)
}

// PinExistingDirectory never creates a protection protocol for an external
// artifact. Only directories that already use the stable GC lock can be pooled.
func PinExistingDirectory(directory string) (*os.File, error) {
	return lockDirectory(directory, unix.LOCK_SH, false)
}

func lockDirectory(directory string, mode int, create bool) (*os.File, error) {
	flags := os.O_RDWR | unix.O_NOFOLLOW
	if create {
		flags |= os.O_CREATE
	}
	path := filepath.Join(directory, ".memory-readers.lock")
	f, err := os.OpenFile(path, flags, 0600)
	if err != nil {
		return nil, err
	}
	if err = unix.Flock(int(f.Fd()), mode|unix.LOCK_NB); err != nil {
		f.Close()
		return nil, err
	}
	id, err := fileIdentity(f)
	var named unix.Stat_t
	if err == nil {
		err = unix.Lstat(path, &named)
	}
	if err == nil && (id.Device != uint64(named.Dev) || id.Inode != named.Ino || named.Mode&unix.S_IFMT != unix.S_IFREG) {
		err = errors.New("memory checkpoint: directory pin identity changed")
	}
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

func OpenTop(ctx context.Context, d Descriptor, opts OpenOptions) (_ *TopBacking, retErr error) {
	if err := d.Validate(); err != nil {
		return nil, err
	}
	if d.Version != Version {
		return nil, errors.New("memory checkpoint: object descriptor requires unified Holder SDK")
	}
	if opts.OpenFile == nil {
		return nil, errors.New("memory checkpoint: missing local carrier opener")
	}
	t := &TopBacking{}
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, t.Close())
		}
	}()
	var err error
	if !opts.SkipDirectoryPin {
		t.pin, err = PinDirectory(opts.Directory)
		if err != nil {
			return nil, err
		}
	}
	r, err := ReadRecord(opts.Directory, d.CheckpointID, d.MemoryID)
	if err != nil {
		return nil, err
	}
	if r.Deleted {
		return nil, ErrDeleted
	}
	if !r.Committed || r.Aborted || r.Discarded || r.MemoryID != d.MemoryID {
		return nil, errors.New("memory checkpoint: uncommitted or mismatched backing")
	}
	if err := RequireLegacyDrained(*r); err != nil {
		return nil, err
	}
	if !r.FileReady {
		return nil, ErrMemoryLost
	}
	t.Map, err = ReadObjectMap(ctx, d, opts.OpenFile)
	if err != nil {
		return nil, err
	}
	file, err := opts.OpenFile(ctx, r.PayloadRef)
	if err != nil {
		return nil, err
	}
	t.reader = &localReader{file: file}
	t.Reader = t.reader
	if file.Size() != d.Size {
		return nil, errors.New("memory checkpoint: payload geometry mismatch")
	}
	latest, err := ReadRecord(opts.Directory, d.CheckpointID, d.MemoryID)
	if err != nil {
		return nil, err
	}
	if !sameCaptureIdentity(*r, *latest) {
		return nil, errors.New("memory checkpoint: backing identity changed")
	}
	if latest.Deleted {
		return nil, ErrDeleted
	}
	return t, nil
}
func (t *TopBacking) Close() error {
	t.once.Do(func() {
		if t.reader != nil {
			t.closeErr = t.reader.Close()
		}
		if t.pin != nil {
			t.closeErr = errors.Join(t.closeErr, t.pin.Close())
		}
	})
	return t.closeErr
}
