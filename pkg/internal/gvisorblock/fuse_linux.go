package gvisorblock

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"golang.org/x/sys/unix"
)

// Fixed subset of linux/fuse.h. Negotiate 7.23 through 7.31, with no
// extensions, writeback cache, locks or kernel readahead. Inodes 2..N+1
// and their file handles are indices into the immutable binding.
const (
	maxIO     = 128 << 10
	inHeader  = 40
	outHeader = 16
	ioHeader  = 40

	lookup      = 1
	forget      = 2
	getattr     = 3
	open        = 14
	read        = 15
	write       = 16
	statfs      = 17
	release     = 18
	fsync       = 20
	getxattr    = 22
	listxattr   = 23
	flush       = 25
	initialize  = 26
	opendir     = 27
	releasedir  = 29
	access      = 34
	batchForget = 42
	fallocate   = 43

	bigWrites = 1 << 5
	directIO  = 1
	keepCache = 2
)

var le = binary.LittleEndian

func (s *session) serve() error {
	in, out := make([]byte, maxIO+4096), make([]byte, maxIO+outHeader)
	defer clear(in)
	defer clear(out)
	started := false
	poll := []unix.PollFd{{Fd: int32(s.dev), Events: unix.POLLIN}, {Fd: int32(s.stop), Events: unix.POLLIN}}
	for {
		if _, err := unix.Poll(poll, -1); err == unix.EINTR {
			continue
		} else if err != nil {
			return err
		}
		if poll[1].Revents != 0 {
			return nil
		}
		n, err := unix.Read(s.dev, in)
		if err == unix.EINTR || err == unix.EAGAIN {
			continue
		}
		if err != nil {
			return err
		}
		if n < inHeader || int(le.Uint32(in)) != n {
			return fmt.Errorf("invalid request size %d", n)
		}
		op := le.Uint32(in[4:])
		if op == forget || op == batchForget {
			continue
		}
		if (op == initialize) == started {
			return errors.New("invalid FUSE init sequence")
		}
		clear(out[:outHeader+128])
		copy(out[8:16], in[8:16])
		<-s.gate
		size, errno := s.request(op, le.Uint64(in[16:]), in[inHeader:n], out[outHeader:])
		le.PutUint32(out, uint32(size+outHeader))
		le.PutUint32(out[4:], uint32(-int32(errno)))
		var w int
		for {
			w, err = unix.Write(s.dev, out[:size+outHeader])
			if err != unix.EINTR {
				break
			}
		}
		s.gate <- struct{}{}
		if err != nil {
			// An interrupted syscall may no longer have a receiver.
			if errors.Is(err, unix.ENOENT) && started {
				continue
			}
			return err
		}
		if w != size+outHeader {
			return io.ErrShortWrite
		}
		if op == initialize {
			if errno != 0 {
				return errno
			}
			started = true
			close(s.ready)
		}
	}
}

func (s *session) attr(out []byte, ino uint64) {
	mode, nlink := uint32(unix.S_IFDIR|0555), uint32(2)
	le.PutUint64(out, ino)
	if ino != 1 {
		n := s.nodes[ino-2]
		le.PutUint64(out[8:], uint64(n.size))
		le.PutUint64(out[16:], (uint64(n.size)+511)/512)
		mode, nlink = unix.S_IFREG|0444, 1
		if n.writer != nil {
			mode = unix.S_IFREG | 0600
		}
	}
	le.PutUint32(out[60:], mode)
	le.PutUint32(out[64:], nlink)
	le.PutUint32(out[68:], uint32(os.Geteuid()))
	le.PutUint32(out[72:], uint32(os.Getegid()))
	le.PutUint32(out[80:], 4096)
}

func (s *session) request(op uint32, ino uint64, in, out []byte) (int, unix.Errno) {
	if op == initialize {
		if len(in) < 16 || le.Uint32(in) != 7 || le.Uint32(in[4:]) < 23 {
			return 0, unix.EPROTO
		}
		le.PutUint32(out, 7)
		le.PutUint32(out[4:], min(31, le.Uint32(in[4:])))
		le.PutUint32(out[12:], le.Uint32(in[12:])&bigWrites)
		le.PutUint32(out[20:], maxIO)
		le.PutUint32(out[24:], 1)
		return 64, 0
	}
	if ino == 0 || ino > uint64(len(s.nodes))+1 {
		return 0, unix.ENOENT
	}
	switch op {
	case lookup:
		if ino != 1 {
			return 0, unix.ENOTDIR
		}
		for i, n := range s.nodes {
			if string(in) != n.name+"\x00" {
				continue
			}
			id := uint64(i + 2)
			le.PutUint64(out, id)
			le.PutUint64(out[8:], 1)
			le.PutUint64(out[16:], 60)
			le.PutUint64(out[24:], 60)
			s.attr(out[40:], id)
			return 128, 0
		}
		return 0, unix.ENOENT
	case getattr:
		le.PutUint64(out, 60)
		s.attr(out[16:], ino)
		return 104, 0
	case opendir:
		if ino != 1 {
			return 0, unix.ENOTDIR
		}
		le.PutUint64(out, ino)
		return 16, 0
	case statfs:
		le.PutUint64(out[24:], uint64(len(s.nodes)+1))
		le.PutUint32(out[40:], 4096)
		le.PutUint32(out[44:], 255)
		le.PutUint32(out[48:], 4096)
		return 80, 0
	case access, release, releasedir:
		return 0, 0
	case getxattr:
		return 0, unix.ENODATA
	case listxattr:
		return 0, unix.ENOSYS
	}
	if ino == 1 {
		return 0, unix.ENOSYS
	}
	n := s.nodes[ino-2]
	switch op {
	case open:
		if len(in) < 8 {
			return 0, unix.EINVAL
		}
		flags := le.Uint32(in)
		mode := uint32(keepCache) // immutable, mmap-capable
		want := uint32(unix.O_RDONLY)
		if n.writer != nil {
			mode = directIO
			want = unix.O_RDWR
		}
		if flags&(unix.O_ACCMODE|unix.O_TRUNC|unix.O_APPEND) != want {
			return 0, unix.EROFS
		}
		le.PutUint64(out, ino)
		le.PutUint32(out[8:], mode)
		return 16, 0
	case read, write:
		if len(in) < ioHeader || le.Uint64(in) != ino {
			return 0, unix.EINVAL
		}
		off, size := int64(le.Uint64(in[8:])), int(le.Uint32(in[16:]))
		if off < 0 || size < 0 || size > maxIO {
			return 0, unix.EINVAL
		}
		if n.writer != nil && s.fenced {
			return 0, unix.EROFS
		}
		if op == read {
			if off >= n.size {
				return 0, 0
			}
			size = int(min(int64(size), n.size-off))
			if !s.admit(false, size) {
				return 0, unix.EIO
			}
			return s.readAt(n.source, out[:size], off)
		}
		if n.writer == nil {
			return 0, unix.EROFS
		}
		if len(in) != ioHeader+size || off > n.size-int64(size) {
			return 0, unix.EINVAL
		}
		if !s.admit(true, size) {
			return 0, unix.EIO
		}
		got, err := n.writer.WriteAtContext(s.ctx, in[ioHeader:], off)
		if err != nil || got != size {
			return 0, unix.EIO
		}
		le.PutUint32(out, uint32(got))
		return 8, 0
	case fallocate:
		// Sentry's FileDevice punches coalesced runs of committed ext4
		// data blocks. Preallocation and all other modes are unsupported.
		if len(in) != 32 || le.Uint64(in) != ino || le.Uint32(in[28:]) != 0 {
			return 0, unix.EINVAL
		}
		if n.writer == nil || s.fenced {
			return 0, unix.EROFS
		}
		if le.Uint32(in[24:]) != unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE {
			return 0, unix.EOPNOTSUPP
		}
		off, length := int64(le.Uint64(in[8:])), int64(le.Uint64(in[16:]))
		// Discard rounds inward. Never acknowledge a punch with partial
		// edges, or mutate any prefix before validating the entire range.
		if off < 0 || length <= 0 || off > n.size-length || off%diffstore.PageSize != 0 || length%diffstore.PageSize != 0 {
			return 0, unix.EINVAL
		}
		// The range can exceed maxIO. Hold the request gate through all
		// chunks and the reply so Fence cannot interleave with a punch.
		for length > 0 {
			chunk := min(length, maxIO)
			if !s.admit(true, int(chunk)) || n.writer.DiscardContext(s.ctx, off, chunk) != nil {
				return 0, unix.EIO
			}
			off += chunk
			length -= chunk
		}
		return 0, 0
	case fsync, flush:
		if len(in) < 8 || le.Uint64(in) != ino {
			return 0, unix.EINVAL
		}
		if n.writer == nil {
			return 0, 0
		}
		if s.fenced {
			// close after ownership handoff
			if op == flush {
				return 0, 0
			}
			return 0, unix.EROFS
		}
		if op == fsync {
			if n.writer.Drain(s.ctx) != nil {
				return 0, unix.EIO
			}
		} else if n.writer.Flush() != nil {
			return 0, unix.EIO
		}
		return 0, 0
	default:
		return 0, unix.ENOSYS
	}
}

func (s *session) admit(write bool, size int) bool {
	return s.ctx.Err() == nil && (s.budget == nil || s.budget.Admit(s.ctx, write, uint64(size)) == nil)
}

func (s *session) readAt(src Source, p []byte, off int64) (int, unix.Errno) {
	var got int
	var err error
	if r, ok := src.(interface {
		ReadAtContext(context.Context, []byte, int64) (int, error)
	}); ok {
		got, err = r.ReadAtContext(s.ctx, p, off)
	} else {
		got, err = src.ReadAt(p, off)
	}
	// A short successful FUSE read could zero-fill cached pages indefinitely.
	if got != len(p) || (err != nil && err != io.EOF) {
		return 0, unix.EIO
	}
	return got, 0
}
