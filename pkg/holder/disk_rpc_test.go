package holder

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

type rpcTestDisk struct {
	*testStream
	bitmap  []byte
	work    atomic.Uint64
	before  func()
	allData bool
}

type rpcTestZero struct{ sparse.Run }

func (rpcTestZero) Kind() sparse.RunKind { return sparse.Zero }

func (d *rpcTestDisk) PresenceBitmap(context.Context) ([]byte, error) {
	return bytes.Clone(d.bitmap), nil
}
func (d *rpcTestDisk) RunAt(off, limit uint64) (sparse.Run, error) {
	if d.before != nil {
		d.before()
	}
	if d.work.Add(limit) > 3*diskWindowPages*diskPageSize {
		return nil, ErrRange
	}
	run, err := d.Source.RunAt(off, min(limit, diskPageSize-off%diskPageSize))
	if err == nil && !d.allData && off/diskPageSize%2 == 1 {
		return rpcTestZero{run}, nil
	}
	return run, err
}

// Logical maximum capacity, with only the bytes used in the assertions
// materialized. Page zero is a hole, odd pages explicit Zero, others Data.
func rpcDisk(t *testing.T) *rpcTestDisk {
	t.Helper()
	const size = 32 << 30
	data := make([]byte, 3*diskPageSize)
	data[2*diskPageSize] = 93
	src, err := sparse.NewSource(bytes.NewReader(data), size, []sparse.Extent{{Size: diskPageSize}})
	if err != nil {
		t.Fatal(err)
	}
	bitmap := bytes.Repeat([]byte{255}, size/diskPageSize/8)
	bitmap[0] &^= 1
	return &rpcTestDisk{testStream: &testStream{Source: src}, bitmap: bitmap}
}

func serveDisk(t *testing.T, stream fetch.Stream) (*Store, *Service, *testBackend, Record) {
	t.Helper()
	store, owner, _ := runtimeFixture(t, 0)
	m := Metadata{Role: "overlay", Entry: "overlay", Size: stream.Size(), PayloadSize: stream.Size()}
	b := &testBackend{stream: stream, metadata: m, changed: make(chan struct{})}
	svc, err := Listen(store, owner, b)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { svc.Close() })
	p := svc.Provider()
	record := Record{Version: Version, ID: "checkpoint-disk", Owner: owner, Origin: Origin{Kind: "disk", Ref: "fixture"}, Metadata: &m, Provider: &p}
	if err = store.Create(record); err != nil {
		t.Fatal(err)
	}
	return store, svc, b, record
}

func TestDiskOpenOnlyTransfersPresence(t *testing.T) {
	ctx := boundedContext(t)
	remote, local := rpcDisk(t), rpcDisk(t)
	store, svc, backend, r := serveDisk(t, remote)
	opener := func(context.Context, Record) (fetch.Stream, error) { return local, nil }
	s, err := Open(ctx, store, r.ID, opener)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	p, err := s.PresenceBitmap(ctx)
	if err != nil || !bytes.Equal(p, remote.bitmap) {
		t.Fatalf("bitmap %d: %v", len(p), err)
	}
	p[0] = 0
	hole, err := s.RunAt(0, s.Size())
	if err != nil || hole.Kind() != sparse.Hole || hole.End() != diskPageSize {
		t.Fatal(hole, err)
	}
	b := make([]byte, 2*diskPageSize+1)
	if _, err = s.ReadAt(ctx, b, 0); err != nil || b[2*diskPageSize] != 93 || remote.work.Load() != 0 {
		t.Fatalf("open, hole or byte read enumerated layout: %d %v", remote.work.Load(), err)
	}
	zero, err := s.RunAt(diskPageSize+3, s.Size())
	if err != nil || zero.Kind() != sparse.Zero || zero.End() != 2*diskPageSize {
		t.Fatal(zero, err)
	}
	first := remote.work.Load()
	data, err := s.RunAt(2*diskPageSize, 1)
	if err != nil || data.Kind() != sparse.Data || data.End() != 2*diskPageSize+1 || first == 0 || first != remote.work.Load() {
		t.Fatalf("expected cached clipped run: %v, work %d -> %d, %v", data, first, remote.work.Load(), err)
	}
	if err = store.PublishLocal(r.ID, r.Owner, "file:///frozen"); err != nil {
		t.Fatal(err)
	}
	close(backend.changed)
	select {
	case <-s.done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !s.local || local.work.Load() != 0 || remote.work.Load() != first {
		t.Fatalf("switch enumerated disk: %v", s.switchErr)
	}
	svc.Close()
	if _, err = data.ReadAt(ctx, b[:1], 0); err != nil || b[0] != 93 {
		t.Fatal("old run failed after switch", err)
	}
	completed, err := Open(ctx, store, r.ID, opener)
	if err != nil {
		t.Fatal(err)
	}
	defer completed.Close()
	if local.work.Load() != 0 {
		t.Fatal("opening completed disk enumerated layout")
	}
}

func TestRaceDiskRunRecoversAfterEOF(t *testing.T) {
	ctx := boundedContext(t)
	remote, local := rpcDisk(t), rpcDisk(t)
	entered, release := make(chan struct{}), make(chan struct{})
	remote.before = func() { close(entered); <-release }
	store, _, _, r := serveDisk(t, remote)
	defer close(release)
	s, err := Open(ctx, store, r.ID, func(context.Context, Record) (fetch.Stream, error) { return local, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	result := make(chan error, 1)
	go func() {
		run, err := s.RunAt(2*diskPageSize, 1)
		if err == nil && run.Kind() != sparse.Data {
			err = ErrConflict
		}
		result <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err = store.PublishLocal(r.ID, r.Owner, "file:///frozen"); err != nil {
		t.Fatal(err)
	}
	s.remote.conn.Close()
	select {
	case err = <-result:
		if err != nil || local.work.Load() == 0 {
			t.Fatal("in-flight run did not switch", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestDiskLayoutMustMatchPresence(t *testing.T) {
	d := rpcDisk(t)
	d.bitmap[0] |= 1
	store, _, _, r := serveDisk(t, d)
	s, err := Open(boundedContext(t), store, r.ID, func(context.Context, Record) (fetch.Stream, error) { return d, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = s.RunAt(0, diskPageSize); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
}

func TestLegacyDiskOpen(t *testing.T) {
	ctx := boundedContext(t)
	stream, err := localStream([]byte("old"))(ctx, Record{})
	if err != nil {
		t.Fatal(err)
	}
	_, _, _, r := serveDisk(t, stream)
	s, _, err := openRPC(ctx, r, "open")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var b [3]byte
	if _, err = s.ReadAt(ctx, b[:], 0); err != nil || string(b[:]) != "old" || s.presence != nil {
		t.Fatal(b, err)
	}
}

func TestDiskOpenFallbackOnlyBeforeFirstByte(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(map[bool]string{false: "old", true: "truncated"}[partial], func(t *testing.T) {
			_, owner, _ := runtimeFixture(t, 0)
			peer, err := resource.IdentifyProcess(os.Getpid())
			if err != nil {
				t.Fatal(err)
			}
			p := Provider{Ref: "@kuasar.holder." + owner, Peer: &peer}
			l, err := net.ListenUnix("unix", &net.UnixAddr{Name: p.Ref, Net: "unix"})
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			r := Record{Origin: Origin{Kind: "disk"}, ID: "disk", Provider: &p}
			done := make(chan error, 1)
			go func() {
				for _, op := range []string{"open-disk", "open"} {
					c, err := l.AcceptUnix()
					if err != nil {
						done <- err
						return
					}
					m, err := readHeader(c)
					if err == nil && m.Type != op {
						err = ErrProtocol
					}
					if err == nil && partial {
						_, err = c.Write([]byte{5, 0, 0, 0})
					}
					if err == nil && op == "open" {
						err = writeFrame(c, message{Type: "source", Provider: &Provider{Ref: "file:///fixed"}, Metadata: &Metadata{Role: "overlay", Entry: "overlay"}}, nil)
					}
					c.Close()
					if err != nil || partial {
						done <- err
						return
					}
				}
				done <- nil
			}()
			_, redirect, err := connectSource(boundedContext(t), nil, r)
			if partial {
				if !errors.Is(err, io.EOF) {
					t.Fatal("retried a partial response", err)
				}
			} else if err != nil || redirect == nil || redirect.Ref != "file:///fixed" {
				t.Fatal(redirect, err)
			}
			if err = <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestReadDiskPresenceRejectsBadFrames(t *testing.T) {
	for _, tc := range []struct {
		at   uint64
		body []byte
	}{{1, []byte{1}}, {0, []byte{2}}, {0, []byte{1, 0}}} {
		var buf bytes.Buffer
		if err := writeFrame(&buf, message{Type: "presence", Offset: &tc.at, Bytes: uint32(len(tc.body))}, tc.body); err != nil {
			t.Fatal(err)
		}
		if _, err := readDiskPresence(&buf, diskPageSize); !errors.Is(err, ErrProtocol) {
			t.Fatal(tc, err)
		}
	}
}

func TestDiskReadLayoutIndependentOfEarlierLookups(t *testing.T) {
	d := rpcDisk(t)
	d.allData = true
	store, _, _, r := serveDisk(t, d)
	s, err := Open(boundedContext(t), store, r.ID, func(context.Context, Record) (fetch.Stream, error) { return d, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// Advertise a full window, evict it, make a shorter lookup and
	// revalidate an unaligned Live READ inside the original Data run.
	for _, q := range []struct{ off, limit uint64 }{
		{diskPageSize, diskWindowPages * diskPageSize},
		{2 << 20, diskPageSize},
		{diskPageSize, diskPageSize},
		{diskPageSize + 3, MaxRead},
	} {
		d.work.Store(0)
		run, err := s.RunAt(q.off, q.limit)
		if err != nil || run.Kind() != sparse.Data || run.Offset() != q.off || run.End() != q.off+q.limit {
			t.Fatalf("query %+v: %v %v", q, run, err)
		}
	}
}

func TestRaceDiskCancelLayoutRequest(t *testing.T) {
	ctx := boundedContext(t)
	d := rpcDisk(t)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	d.before = sync.OnceFunc(func() { close(entered); <-release })
	store, _, _, r := serveDisk(t, d)
	defer unblock()
	s, err := Open(ctx, store, r.ID, func(context.Context, Record) (fetch.Stream, error) { return d, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	query, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := s.RunAtContext(query, 2*diskPageSize, 1); done <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	select {
	case err = <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var b [1]byte
	if _, err = s.ReadAt(ctx, b[:], 2*diskPageSize); err != nil || b[0] != 93 {
		t.Fatal("cancel blocked independent read", err)
	}
	unblock()
	if _, err = s.RunAtContext(ctx, 2*diskPageSize, 1); err != nil {
		t.Fatal(err)
	}
}

func TestDiskLayoutRequiresID(t *testing.T) {
	for _, body := range []string{`{"type":"disk-layout","bytes":19}`, `{"type":"disk-layout","bytes":19,"id":null}`} {
		frame := binary.LittleEndian.AppendUint32(nil, uint32(len(body)))
		if _, err := readHeader(bytes.NewReader(append(frame, body...))); !errors.Is(err, ErrProtocol) {
			t.Fatal(body, err)
		}
	}
}
