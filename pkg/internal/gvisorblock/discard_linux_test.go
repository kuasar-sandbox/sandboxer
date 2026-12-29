package gvisorblock

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/vhost"
	"golang.org/x/sys/unix"
)

const punchMode = unix.FALLOC_FL_PUNCH_HOLE | unix.FALLOC_FL_KEEP_SIZE

func punchRequest(fh, off, size uint64, mode uint32) []byte {
	in := make([]byte, 32)
	le.PutUint64(in, fh)
	le.PutUint64(in[8:], off)
	le.PutUint64(in[16:], size)
	le.PutUint32(in[24:], mode)
	return in
}

func TestPunchProtocol(t *testing.T) {
	d := testDisk(t)
	s := &session{ctx: t.Context(), nodes: []node{{size: d.Size()}, {size: d.Size(), writer: d}}}
	valid := punchRequest(3, 0, 4096, punchMode)
	padding := bytes.Clone(valid)
	padding[28] = 1
	for i, tt := range []struct {
		ino  uint64
		in   []byte
		want unix.Errno
	}{
		{2, punchRequest(2, 0, 4096, punchMode), unix.EROFS},
		{3, punchRequest(2, 0, 4096, punchMode), unix.EINVAL},
		{3, valid[:31], unix.EINVAL},
		{3, append(bytes.Clone(valid), 0), unix.EINVAL},
		{3, padding, unix.EINVAL},
		{3, punchRequest(3, 0, 4096, 0), unix.EOPNOTSUPP},
		{3, punchRequest(3, 0, 4096, unix.FALLOC_FL_PUNCH_HOLE), unix.EOPNOTSUPP},
		{3, punchRequest(3, 0, 4096, punchMode|unix.FALLOC_FL_ZERO_RANGE), unix.EOPNOTSUPP},
		{3, punchRequest(3, 1, 8192, punchMode), unix.EINVAL},
		{3, punchRequest(3, 0, 4097, punchMode), unix.EINVAL},
		{3, punchRequest(3, 0, 0, punchMode), unix.EINVAL},
		{3, punchRequest(3, 1<<63, 4096, punchMode), unix.EINVAL},
		{3, punchRequest(3, 0, 1<<63, punchMode), unix.EINVAL},
		{3, punchRequest(3, 1<<63-4096, 8192, punchMode), unix.EINVAL},
		{3, punchRequest(3, 4096, uint64(d.Size()), punchMode), unix.EINVAL},
	} {
		if n, err := s.request(fallocate, tt.ino, tt.in, nil); n != 0 || err != tt.want {
			t.Errorf("case %d: n=%d err=%v, want %v", i, n, err, tt.want)
		}
	}
	if d.DirtyCount() != 0 {
		t.Fatal("invalid punch reached disk")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := d.DiscardContext(ctx, 0, 4096); !errors.Is(err, context.Canceled) || d.DirtyCount() != 0 {
		t.Fatalf("canceled discard: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.request(fallocate, 3, valid, nil); err != unix.EIO {
		t.Fatalf("failed backend: %v", err)
	}
}

// Exercise the wire handler even when CI cannot mount /dev/fuse.
func TestPunchPreservesCheckpoint(t *testing.T) {
	const size = 2*maxIO + 3*4096
	ctx := t.Context()
	base := count(bytes.Repeat([]byte{'B'}, size))
	d, err := diffstore.OpenDisk(filepath.Join(t.TempDir(), "active.diff"), base, diffstore.DiffInit{CreateSize: size}, diffstore.WithCheckpoint("root", "base"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	before := bytes.Repeat([]byte{'D'}, size)
	if _, err := d.WriteAt(before, 0); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(ctx, "before"); err != nil {
		t.Fatal(err)
	}
	s := &session{ctx: ctx, nodes: []node{{source: d, size: d.Size(), writer: d}}}
	if _, err := s.request(fallocate, 2, punchRequest(2, 4096, size-8192, punchMode), nil); err != 0 {
		t.Fatal(err)
	}
	after := bytes.Clone(before)
	clear(after[4096 : size-4096])
	got := make([]byte, size)
	if _, err := d.ReadAt(got, 0); err != nil || !bytes.Equal(got, after) {
		t.Fatalf("active punch: %v", err)
	}
	if err := d.Checkpoint(ctx, "after"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.WriteAt([]byte("next"), 4096); err != nil {
		t.Fatal(err)
	}
	if err := d.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[diffstore.CheckpointID][]byte{"before": before, "after": after} {
		view, err := d.Export(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		n, err := view.ReadAt(ctx, got, 0)
		view.Close()
		if err != nil || n != size || !bytes.Equal(got, want) {
			t.Fatalf("checkpoint %s: n=%d err=%v", name, n, err)
		}
	}
}

func TestFUSEPunchFence(t *testing.T) {
	d := testDisk(t)
	b, err := Open(t.Context(), count(bytes.Repeat([]byte{'L'}, 4096)), d, nil)
	checkMount(t, err)
	defer b.Close()
	_, upper := b.Files()
	at := d.Size() - 4096
	if _, err := upper.WriteAt([]byte("live"), at); err != nil {
		t.Fatal(err)
	}
	if err := b.Fence(t.Context()); err != nil {
		t.Fatal(err)
	}
	frozen, err := d.FreezeCheckpoint(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer frozen.Abort()
	punch := func() error { return unix.Fallocate(int(upper.Fd()), punchMode, at, 4096) }
	if err := punch(); !errors.Is(err, unix.EROFS) {
		t.Fatalf("fenced punch: %v", err)
	}
	if err := frozen.Abort(); err != nil {
		t.Fatal(err)
	}
	if err := b.Resume(); err != nil {
		t.Fatal(err)
	}
	var got [4]byte
	if _, err := upper.ReadAt(got[:], at); err != nil || string(got[:]) != "live" {
		t.Fatalf("abort: %q, %v", got, err)
	}
	if err := punch(); err != nil {
		t.Fatal(err)
	}
	if _, err := upper.ReadAt(got[:], at); err != nil || got != [4]byte{} {
		t.Fatalf("resumed punch: %q, %v", got, err)
	}
	if st, err := upper.Stat(); err != nil || st.Size() != d.Size() {
		t.Fatalf("capacity changed: %v %v", st, err)
	}
}

func TestFUSEPunchQoSAndClose(t *testing.T) {
	d := testDisk(t)
	if _, err := d.WriteAt(bytes.Repeat([]byte{1}, 2*maxIO), 0); err != nil {
		t.Fatal(err)
	}
	budget := vhost.NewIOController(vhost.IOLimits{}, vhost.IOLimits{WriteBandwidth: 1}).NewDisk()
	b, err := OpenWritable(t.Context(), d, budget)
	checkMount(t, err)
	defer b.Close()
	_, upper := b.Files()
	fd := int(upper.Fd())
	done := make(chan error, 1)
	go func() { done <- unix.Fallocate(fd, punchMode, 0, 2*maxIO) }()
	// Wait until the first chunk is visible while the next is throttled.
	deadline := time.Now().Add(5 * time.Second)
	var got [1]byte
	for {
		if _, err := d.ReadAt(got[:], maxIO-1); err != nil {
			t.Fatal(err)
		}
		if got[0] == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("first chunk did not finish")
		}
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := b.Fence(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("fence during punch: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err == nil {
		t.Fatal("canceled punch succeeded")
	}
	if _, err := d.ReadAt(got[:], maxIO); err != nil || got[0] != 1 {
		t.Fatalf("unadmitted chunk mutated: %d %v", got[0], err)
	}
}
