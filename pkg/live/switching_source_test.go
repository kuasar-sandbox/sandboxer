package live

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

type switchingTestBackend struct {
	sparse.Source
	entered, unblock, closed chan struct{}
	once                     sync.Once
}

func (s *switchingTestBackend) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if s.entered != nil {
		s.once.Do(func() { close(s.entered) })
		select {
		case <-s.unblock:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return s.Source.ReadAt(ctx, b, off)
}
func (s *switchingTestBackend) Close() error { close(s.closed); return nil }

func TestSwitchLocalDoesNotWaitForOldReadAndOldRunUsesNewReader(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a, _ := sparse.NewSource(bytes.NewReader([]byte("old")), 3, nil)
	b, _ := sparse.NewSource(bytes.NewReader([]byte("new")), 3, nil)
	old := &switchingTestBackend{Source: a, entered: make(chan struct{}), unblock: make(chan struct{}), closed: make(chan struct{})}
	local := &switchingTestBackend{Source: b, closed: make(chan struct{})}
	stable, err := NewSwitchingSource(Metadata{Ref: testRef(t, "switch"), Role: "overlay", Entry: "overlay", Size: 3, PayloadSize: 3}, old)
	if err != nil {
		t.Fatal(err)
	}
	borrow, err := stable.Borrow()
	if err != nil {
		t.Fatal(err)
	}
	run, err := borrow.RunAt(0, 3)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { data := make([]byte, 3); _, err := borrow.ReadAt(ctx, data, 0); done <- err }()
	select {
	case <-old.entered:
	case <-ctx.Done():
		t.Fatal("old read did not start")
	}
	if err := stable.SwitchLocal(local); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 3)
	if _, err := run.ReadAt(ctx, data, 0); err != nil || string(data) != "new" {
		t.Fatal("old run did not borrow the new backend", err)
	}
	select {
	case <-old.closed:
		t.Fatal("closed an in-flight old reader")
	default:
	}
	stable.Close()
	stable.Close()
	if _, err := borrow.ReadAt(ctx, data, 0); err != nil {
		t.Fatal("owner close consumed another borrow", err)
	}
	close(old.unblock)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	select {
	case <-old.closed:
	case <-ctx.Done():
		t.Fatal("old reader did not drain")
	}
	borrow.Close()
	borrow.Close()
	stable.WaitClosed()
	select {
	case <-local.closed:
	default:
		t.Fatal("local reader leaked")
	}
}

type pendingDiskRun struct {
	*switchingTestBackend
	started, resume chan struct{}
}

func (d *pendingDiskRun) RunAt(off, limit uint64) (sparse.Run, error) {
	close(d.started)
	<-d.resume
	return d.Source.RunAt(off, limit)
}

// TestRaceDiskRunSwitch exercises backend retirement while RunAt holds an I/O
// reference, followed by a read through that run after the original disk closed.
func TestRaceDiskRunSwitch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	oldSource, _ := sparse.NewSource(bytes.NewReader(bytes.Repeat([]byte("a"), 4096)), 4096, nil)
	nextSource, _ := sparse.NewSource(bytes.NewReader(bytes.Repeat([]byte("b"), 4096)), 4096, nil)
	old := &pendingDiskRun{switchingTestBackend: &switchingTestBackend{Source: oldSource, closed: make(chan struct{})}, started: make(chan struct{}), resume: make(chan struct{})}
	next := &switchingTestBackend{Source: nextSource, closed: make(chan struct{})}
	coverage := []byte{1}
	disk, err := NewSwitchingDisk(old, coverage)
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	unblock := sync.OnceFunc(func() { close(old.resume) })
	defer unblock()
	coverage[0] = 0
	var run sparse.Run
	done := make(chan error, 1)
	go func() { var err error; run, err = disk.RunAt(10, 3); done <- err }()
	select {
	case <-old.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err = disk.SwitchLocal(next); err != nil {
		t.Fatal(err)
	}
	select {
	case <-old.closed:
		t.Fatal("retired a busy disk")
	default:
	}
	unblock()
	select {
	case err = <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	disk.WaitRemoteDrained()
	select {
	case <-old.closed:
	default:
		t.Fatal("previous disk still held")
	}
	p, err := disk.PresenceBitmap(ctx)
	if err != nil || !bytes.Equal(p, []byte{1}) {
		t.Fatalf("lost frozen coverage %x: %v", p, err)
	}
	dst := make([]byte, 3)
	if _, err = run.ReadAt(ctx, dst, 0); err != nil || string(dst) != "bbb" {
		t.Fatalf("retained run read %q: %v", dst, err)
	}
}
