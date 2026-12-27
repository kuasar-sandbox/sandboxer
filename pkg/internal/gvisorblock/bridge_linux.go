// Package gvisorblock provides private, fixed-size byte streams for Sentry.
// Only opaque handles cross the boundary. All application filesystem operations
// (including format checks, mount and overlay assembly) belong inside Sentry.
package gvisorblock

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"sync"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/vhost"
	"golang.org/x/sys/unix"
)

// Source describes one caller-authorized immutable range. The caller keeps
// it and all its dependencies alive until Close returns. Blocking external
// sources should also implement ReadAtContext for prompt teardown.
type Source interface {
	io.ReaderAt
	Size() int64
}

type node struct {
	name   string
	source Source
	size   int64
	writer *diffstore.Disk
}

type session struct {
	nodes     []node
	budget    *vhost.DiskIOBudget
	dev, stop int
	files     []*os.File

	ctx         context.Context
	cancel      context.CancelFunc
	ready, done chan struct{}
	// One frontend per generation. The same gate covers admission, I/O,
	// completion and transitions to/from the capture barrier.
	gate      chan struct{}
	fenced    bool
	serveErr  error // published by close(done)
	closeOnce sync.Once
	closeErr  error
}

// Bridge binds one logical disk: an optional immutable lower and an active writable
// generation. No file descriptors or cached inodes are shared across binds.
type Bridge struct{ *session }

// Open borrows the pinned sources and their shared logical disk budget. The
// context covers setup, not the lifetime of a successful binding.
func Open(ctx context.Context, lower diffstore.BlockReader, upper *diffstore.Disk, budget *vhost.DiskIOBudget) (*Bridge, error) {
	if lower == nil || upper == nil || lower == upper {
		return nil, errors.New("gvisorblock: need two distinct root sources")
	}
	if _, mutable := lower.(*diffstore.Disk); mutable {
		return nil, errors.New("gvisorblock: lower must be immutable")
	}
	lo := lower.Size()
	if lo <= 0 || lo%diffstore.PageSize != 0 {
		return nil, fmt.Errorf("gvisorblock: invalid lower size %d", lo)
	}
	return openDisk(ctx, []node{{name: "lower", source: lower, size: lo}}, upper, budget)
}

// OpenWritable exports an independent ext4 data disk without a synthetic lower.
func OpenWritable(ctx context.Context, disk *diffstore.Disk, budget *vhost.DiskIOBudget) (*Bridge, error) {
	return openDisk(ctx, nil, disk, budget)
}

func openDisk(ctx context.Context, nodes []node, upper *diffstore.Disk, budget *vhost.DiskIOBudget) (*Bridge, error) {
	if upper == nil {
		return nil, errors.New("gvisorblock: missing writable disk")
	}
	hi := upper.Size()
	if hi <= 0 || hi%diffstore.PageSize != 0 || hi > diffstore.MaxWritableSize {
		return nil, fmt.Errorf("gvisorblock: invalid writable size %d", hi)
	}
	if err := upper.Err(); err != nil {
		return nil, err
	}
	nodes = append(nodes, node{name: "upper", source: upper, size: hi, writer: upper})
	s, root, err := start(ctx, nodes, budget)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	for _, n := range s.nodes {
		flags := unix.O_RDONLY
		if n.writer != nil {
			flags = unix.O_RDWR
		}
		fd, err := unix.Openat(int(root.Fd()), n.name, flags|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("gvisorblock: open %s: %w", n.name, err), s.Close())
		}
		s.files = append(s.files, os.NewFile(uintptr(fd), n.name))
	}
	return &Bridge{s}, nil
}

// Files returns borrowed handles for transfer to Sentry, in lower/upper order.
// A standalone ext4 data disk has a nil lower.
func (b *Bridge) Files() (lower, upper *os.File) {
	if len(b.files) == 1 {
		return nil, b.files[0]
	}
	return b.files[0], b.files[1]
}

// Fence is called after the Sentry's prepare barrier. Wait for admitted I/O
// including replies, then deny new accesses to the mutable generation. Dirty
// pages remain under DiffStore ownership for FreezeCheckpoint to acquire.
func (b *Bridge) Fence(ctx context.Context) error {
	select {
	case <-b.gate:
		defer func() { b.gate <- struct{}{} }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := b.ctx.Err(); err != nil {
		return errors.Join(err, b.Err())
	}
	if err := b.nodes[len(b.nodes)-1].writer.Err(); err != nil {
		return err
	}
	b.fenced = true
	return nil
}

// Resume reopens admission after the caller has rolled back DiffStore. Never
// resume a committed generation. Retire it by closing the bridge instead.
func (b *Bridge) Resume() error {
	<-b.gate
	defer func() { b.gate <- struct{}{} }()
	if err := b.ctx.Err(); err != nil {
		return errors.Join(err, b.Err())
	}
	if err := b.nodes[len(b.nodes)-1].writer.Err(); err != nil {
		return err
	}
	b.fenced = false
	return nil
}

// Images owns an immutable runsc restore directory, independent of root I/O.
type Images struct{ *session }

// OpenImages exposes exactly the three restore streams. Metadata and payload
// are already validated by the snapshot reader. No bytes are read at bind.
func OpenImages(ctx context.Context, checkpoint, meta, pages Source) (*Images, error) {
	if checkpoint == nil || meta == nil || pages == nil {
		return nil, errors.New("gvisorblock: incomplete restore sources")
	}
	nodes := []node{
		{name: "checkpoint.img", source: checkpoint, size: checkpoint.Size()},
		{name: "pages_meta.img", source: meta, size: meta.Size()},
		{name: "pages.img", source: pages, size: pages.Size()},
	}
	if nodes[0].size <= 0 || nodes[1].size <= 0 || nodes[2].size < 0 {
		return nil, errors.New("gvisorblock: invalid restore sizes")
	}
	s, root, err := start(ctx, nodes, nil)
	if err != nil {
		return nil, err
	}
	s.files = []*os.File{root}
	return &Images{s}, nil
}

// Dir returns a borrowed O_PATH directory. Pass it as an inherited descriptor
// N to runsc with --image-path=/proc/self/fd/N. Keep Images alive through exit.
func (i *Images) Dir() *os.File { return i.files[0] }

// Done closes on connection failure or shutdown.
func (s *session) Done() <-chan struct{} { return s.done }

// Err returns the terminal serving failure after Done closes.
func (s *session) Err() error {
	select {
	case <-s.done:
		return s.serveErr
	default:
		return nil
	}
}

// Close cancels pending backends, ends future servicing of donated files even
// when a recipient holds a duplicate, and joins the worker before returning source ownership.
func (s *session) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		for _, f := range s.files {
			s.closeErr = errors.Join(s.closeErr, f.Close())
		}
		var wake [8]byte
		le.PutUint64(wake[:], 1)
		for {
			if _, err := unix.Write(s.stop, wake[:]); err != unix.EINTR {
				break
			}
		}
		<-s.done
		unix.Close(s.stop)
		s.closeErr = errors.Join(s.closeErr, s.serveErr)
	})
	return s.closeErr
}

func start(ctx context.Context, nodes []node, budget *vhost.DiskIOBudget) (*session, *os.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	// Poll a separate eventfd on shutdown. The recipient can still hold a
	// donated FD, so unmount on the last close cannot wake us reliably.
	fd, err := unix.Open("/dev/fuse", unix.O_CLOEXEC|unix.O_RDWR|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("gvisorblock: open /dev/fuse: %w", err)
	}
	stop, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil {
		unix.Close(fd)
		return nil, nil, err
	}
	root, err := mount(fd, nodes[len(nodes)-1].writer == nil)
	if err != nil {
		unix.Close(fd)
		unix.Close(stop)
		return nil, nil, fmt.Errorf("gvisorblock: detached FUSE mount: %w", err)
	}
	s := &session{dev: fd, stop: stop, nodes: nodes, budget: budget, ready: make(chan struct{}), done: make(chan struct{}), gate: make(chan struct{}, 1)}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.gate <- struct{}{}
	go func() {
		defer close(s.done)
		defer s.cancel()
		defer unix.Close(s.dev)
		if err := s.serve(); err != nil && s.ctx.Err() == nil {
			s.serveErr = fmt.Errorf("gvisorblock: serve: %w", err)
		}
	}()
	select {
	case <-ctx.Done():
		err = ctx.Err()
	case <-s.done:
		err = errors.New("gvisorblock: FUSE stopped during startup")
	case <-s.ready:
		return s, root, nil
	}
	return nil, nil, errors.Join(err, root.Close(), s.Close())
}

// A detached mount is never attached to any host path, even transiently.
// There is no path lookup in a shared namespace and no unmount cleanup on
// crash. allow_other permits the donated files to survive Sentry's UID drop.
func mount(fd int, readonly bool) (*os.File, error) {
	fs, err := unix.Fsopen("fuse", unix.FSOPEN_CLOEXEC)
	if err != nil {
		return nil, err
	}
	defer unix.Close(fs)
	// FUSE takes the fd as a decimal mount option, not FSCONFIG_SET_FD.
	for _, p := range [][2]string{
		{"fd", strconv.Itoa(fd)}, {"rootmode", "40000"},
		{"user_id", strconv.Itoa(os.Geteuid())}, {"group_id", strconv.Itoa(os.Getegid())},
		{"max_read", strconv.Itoa(maxIO)},
	} {
		if err = unix.FsconfigSetString(fs, p[0], p[1]); err != nil {
			return nil, err
		}
	}
	for _, key := range []string{"default_permissions", "allow_other"} {
		if err = unix.FsconfigSetFlag(fs, key); err != nil {
			return nil, err
		}
	}
	if err = unix.FsconfigCreate(fs); err != nil {
		return nil, err
	}
	attrs := unix.MOUNT_ATTR_NODEV | unix.MOUNT_ATTR_NOSUID
	if readonly {
		attrs |= unix.MOUNT_ATTR_RDONLY | unix.MOUNT_ATTR_NOEXEC
	}
	m, err := unix.Fsmount(fs, unix.FSMOUNT_CLOEXEC, attrs)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(m), "gvisorblock"), nil
}
