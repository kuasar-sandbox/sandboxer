package gvisorblock

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/vhost"
	"golang.org/x/sys/unix"
)

type counted struct {
	*bytes.Reader
	read atomic.Int64
}

func count(b []byte) *counted { return &counted{Reader: bytes.NewReader(b)} }

func (c *counted) Close() error { return nil }

func (c *counted) ReadAt(p []byte, off int64) (int, error) {
	n, err := c.Reader.ReadAt(p, off)
	c.read.Add(int64(n))
	return n, err
}

func checkMount(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		return
	}
	if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.EPERM) || errors.Is(err, unix.EACCES) || errors.Is(err, unix.ENOSYS) {
		t.Skipf("requires /dev/fuse and permission to create a detached mount: %v", err)
	}
	t.Fatal(err)
}

func testDisk(t *testing.T) *diffstore.Disk {
	t.Helper()
	path := filepath.Join(t.TempDir(), "root.diff")
	d, err := diffstore.OpenDisk(path, nil, diffstore.DiffInit{CreateSize: 2 << 20}, diffstore.WithCheckpoint("root", "base"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	return d
}

func TestFUSEWritable(t *testing.T) {
	d := testDisk(t)
	b, err := OpenWritable(t.Context(), d, nil)
	checkMount(t, err)
	defer b.Close()
	lo, rw := b.Files()
	if lo != nil || rw == nil {
		t.Fatal("single writable disk has invalid descriptors")
	}
	if _, err := rw.WriteAt([]byte("before"), 4096); err != nil {
		t.Fatal(err)
	}
	if err := b.Fence(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := rw.WriteAt([]byte("denied"), 4096); !errors.Is(err, unix.EROFS) {
		t.Fatalf("fenced write: %v", err)
	}
	if err := b.Resume(); err != nil {
		t.Fatal(err)
	}
	if _, err := rw.WriteAt([]byte("after!"), 4096); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 6)
	if _, err := d.ReadAt(data, 4096); err != nil || string(data) != "after!" {
		t.Fatalf("read %q: %v", data, err)
	}
}

func TestFUSERoot(t *testing.T) {
	lo := count(bytes.Repeat([]byte{'L'}, 4<<20))
	d := testDisk(t)
	b, err := Open(t.Context(), lo, d, nil)
	checkMount(t, err)
	defer func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	}()
	lower, upper := b.Files()
	if lo.read.Load() != 0 {
		t.Fatal("eager lower reads")
	}
	if _, err = lower.WriteAt([]byte{1}, 0); err == nil {
		t.Fatal("writable lower")
	}
	data, err := unix.Mmap(int(lower.Fd()), 1<<20, 4096, unix.PROT_READ, unix.MAP_PRIVATE)
	if err != nil {
		t.Fatal(err)
	}
	if data[0] != 'L' || lo.read.Load() == 0 || lo.read.Load() >= lo.Size() {
		t.Fatal("lower mmap was not lazy")
	}
	if err = unix.Munmap(data); err != nil {
		t.Fatal(err)
	}
	writeAt := func(want string, off int64) {
		t.Helper()
		if _, err := upper.WriteAt([]byte(want), off); err != nil {
			t.Fatal(err)
		}
		for _, r := range []io.ReaderAt{d, upper} {
			got := make([]byte, len(want))
			if _, err := r.ReadAt(got, off); err != nil || string(got) != want {
				t.Fatalf("got %q: %v", got, err)
			}
		}
	}
	writeAt("cross-page", 4095)
	if err = upper.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err = upper.WriteAt([]byte("overrun"), d.Size()-1); err == nil {
		t.Fatal("write past end")
	}
	if err = upper.Truncate(4096); err == nil {
		t.Fatal("changed capacity")
	}
	writeAt("capture", 8192)
	if err = b.Fence(t.Context()); err != nil {
		t.Fatal(err)
	}
	frozen, err := d.FreezeCheckpoint(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer frozen.Abort()
	if _, err = upper.WriteAt([]byte("late"), 8192); !errors.Is(err, unix.EROFS) {
		t.Fatalf("late write: %v", err)
	}
	if err = frozen.Abort(); err != nil {
		t.Fatal(err)
	}
	if err = b.Resume(); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len("capture"))
	if _, err = upper.ReadAt(got, 8192); err != nil || string(got) != "capture" {
		t.Fatalf("abort changed disk: %q: %v", got, err)
	}
	writeAt("resumed", 8192)
	if err = b.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = d.ReadAt(got, 8192); err != nil || string(got) != "resumed" {
		t.Fatalf("backing disk closed: %q: %v", got, err)
	}
}

func TestFUSEImages(t *testing.T) {
	if os.Getenv("KUASAR_TEST_RESTORE_FD") == "3" {
		root, err := unix.Open("/proc/self/fd/3", unix.O_RDONLY|unix.O_DIRECTORY, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer unix.Close(root)
		for name, want := range map[string]string{"checkpoint.img": "state", "pages_meta.img": "meta", "pages.img": "data"} {
			fd, err := unix.Openat2(root, name, &unix.OpenHow{Flags: unix.O_RDONLY, Resolve: unix.RESOLVE_BENEATH})
			if err != nil {
				t.Fatal(err)
			}
			var p [4]byte
			got, err := unix.Pread(fd, p[:], 0)
			unix.Close(fd)
			if err != nil || got != len(p) || string(p[:]) != want[:4] {
				t.Fatalf("%s: %q: %v", name, p, err)
			}
		}
		return
	}
	pages := count(bytes.Repeat([]byte("data"), 1<<20))
	s, err := OpenImages(t.Context(), bytes.NewReader([]byte("state")), bytes.NewReader([]byte("meta")), pages)
	checkMount(t, err)
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()
	if pages.read.Load() != 0 {
		t.Fatal("page payload read at bind")
	}
	path := fmt.Sprintf("/proc/self/fd/%d", s.Dir().Fd())
	if _, err = os.Stat(filepath.Join(path, "other")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected node: %v", err)
	}
	f, err := os.OpenFile(filepath.Join(path, "pages.img"), os.O_RDWR, 0)
	if err == nil {
		f.Close()
		t.Fatal("writable pages")
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestFUSEImages$")
	cmd.Env = append(os.Environ(), "KUASAR_TEST_RESTORE_FD=3")
	cmd.ExtraFiles = []*os.File{s.Dir()}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("restore: %v: %s", err, out)
	}
	if n := pages.read.Load(); n == 0 || n >= pages.Size() {
		t.Fatalf("read %d/%d", n, pages.Size())
	}
	remote, err := os.Open(filepath.Join(path, "pages.img"))
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = remote.ReadAt(make([]byte, 4), pages.Size()-4); err == nil {
		t.Fatal("uncached access after close")
	}
}

func TestFUSEQoS(t *testing.T) {
	lo := count(bytes.Repeat([]byte{'L'}, 4<<20))
	budget := vhost.NewIOController(vhost.IOLimits{}, vhost.IOLimits{ReadBandwidth: 1}).NewDisk()
	b, err := Open(t.Context(), lo, testDisk(t), budget)
	checkMount(t, err)
	defer b.Close()
	lower, upper := b.Files()
	if _, err = lower.ReadAt(make([]byte, 1), 0); err != nil {
		t.Fatal(err)
	}
	pending := make(chan error, 1)
	go func() { _, err := upper.ReadAt(make([]byte, 1), 0); pending <- err }()
	select {
	case err := <-pending:
		t.Fatalf("upper did not share lower rate budget: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err = b.Fence(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("fence while pending: %v", err)
	}
	if err = b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-pending; err == nil {
		t.Fatal("canceled operation succeeded")
	}
}

// Exercise bounds and source errors even on unprivileged CI workers.
func TestByteProtocol(t *testing.T) {
	d := testDisk(t)
	lo := count([]byte("x"))
	s := &session{ctx: t.Context(), nodes: []node{{name: "lower", source: lo, size: 4}, {name: "upper", source: d, size: d.Size(), writer: d}}}
	out := make([]byte, maxIO)
	in := func(id, off, size uint64) []byte {
		b := make([]byte, ioHeader+1)
		le.PutUint64(b, id)
		le.PutUint64(b[8:], off)
		le.PutUint32(b[16:], uint32(size))
		return b
	}
	for _, tt := range []struct {
		op   uint32
		ino  uint64
		body []byte
		want unix.Errno
	}{
		{lookup, 1, []byte("../host\x00"), unix.ENOENT},
		{open, 2, []byte{unix.O_WRONLY, 0, 0, 0, 0, 0, 0, 0}, unix.EROFS},
		{read, 2, in(2, 0, 4), unix.EIO}, // unexpected short read
		{read, 2, in(2, 4, 1), 0},
		{read, 2, in(2, 1<<63, 1), unix.EINVAL},
		{write, 2, in(2, 0, 1), unix.EROFS},
		{write, 3, in(2, 0, 1), unix.EINVAL},
		{write, 3, in(3, 0, 2), unix.EINVAL},
		{write, 3, in(3, 0, maxIO+1), unix.EINVAL},
		{write, 3, in(3, uint64(d.Size()), 1), unix.EINVAL},
		{write, 3, in(3, 0, 1)[:ioHeader-1], unix.EINVAL},
	} {
		if n, err := s.request(tt.op, tt.ino, tt.body, out); n != 0 || err != tt.want {
			t.Errorf("op=%d ino=%d n=%d err=%v want %v", tt.op, tt.ino, n, err, tt.want)
		}
	}
	if d.DirtyCount() != 0 {
		t.Fatal("invalid request reached disk")
	}
	if _, err := Open(t.Context(), d, d, nil); err == nil {
		t.Fatal("alias accepted")
	}
	if _, err := Open(t.Context(), lo, d, nil); err == nil {
		t.Fatal("unaligned lower accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := OpenImages(ctx, lo, lo, lo); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
