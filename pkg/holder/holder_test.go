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
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

type testStream struct {
	sparse.Source
	read func(context.Context, []byte, uint64) (int, error)
}

func (s *testStream) Close() error { return nil }
func (s *testStream) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if s.read != nil {
		return s.read(ctx, b, off)
	}
	return s.Source.ReadAt(ctx, b, off)
}

type testBackend struct {
	open     func(context.Context, string) (fetch.Stream, Metadata, error)
	stream   fetch.Stream
	metadata Metadata
	changed  chan struct{}
	deleted  atomic.Int32
	store    *Store
	owner    string
}

func (b *testBackend) Open(ctx context.Context, id string) (fetch.Stream, Metadata, error) {
	if b.open != nil {
		return b.open(ctx, id)
	}
	return b.stream, b.metadata, nil
}
func (b *testBackend) Changed(string) <-chan struct{} { return b.changed }
func (b *testBackend) Delete(_ context.Context, id string) error {
	b.deleted.Add(1)
	return b.store.FinishDelete(id, b.owner, func(Record) error { return nil })
}

func liveRef(t *testing.T, id string) string {
	t.Helper()
	ref, err := manifest.NewLiveRef(manifest.LiveLocator{SandboxID: "test", CheckpointID: "cp", ArtifactID: "overlay/" + id})
	if err != nil {
		t.Fatal(err)
	}
	return ref.String()
}

func fixture(t *testing.T) (*Store, *Service, *testBackend, Record, []byte) {
	t.Helper()
	return fixtureConfigured(t, nil)
}

func fixtureConfigured(t *testing.T, configure func(*testBackend)) (*Store, *Service, *testBackend, Record, []byte) {
	t.Helper()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	owner, err := resource.NewClientID()
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 3*MaxRead+19)
	for i := range data {
		data[i] = byte(i*13 + i/4096)
	}
	raw, err := sparse.NewSource(bytes.NewReader(data), uint64(len(data)), nil)
	if err != nil {
		t.Fatal(err)
	}
	b := &testBackend{stream: &testStream{Source: raw}, metadata: Metadata{Role: "overlay", Entry: "overlay", Size: uint64(len(data)), PayloadSize: uint64(len(data))}, changed: make(chan struct{}), store: store, owner: owner}
	r := Record{Version: Version, ID: "immutable-test-object", Owner: owner, Origin: Origin{Kind: "live", Ref: liveRef(t, "fixture"), Binding: "authenticated-scope"}, Metadata: &b.metadata}
	claim, err := store.Claim([]Record{r}, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { claim.Close() })
	if configure != nil {
		configure(b)
	}
	s, err := Listen(store, owner, b)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	p := s.Provider()
	if err = store.Update(r.ID, owner, func(r *Record) error { r.Provider = &p; return nil }); err != nil {
		t.Fatal(err)
	}
	r, err = store.Read(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	return store, s, b, r, data
}
func localStream(data []byte) LocalOpener {
	return func(context.Context, Record) (fetch.Stream, error) {
		source, err := sparse.NewSource(bytes.NewReader(data), uint64(len(data)), nil)
		return &testStream{Source: source}, err
	}
}
func boundedContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestConcurrentReadsOneConnectionAndLocalSwitch(t *testing.T) {
	store, service, backend, r, data := fixture(t)
	ctx := boundedContext(t)
	s, err := Open(ctx, store, r.ID, localStream(data))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	oldRun, err := s.RunAt(0, uint64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < MaxPending*2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			off := uint64(i * 4096)
			b := make([]byte, 4096)
			if n, err := s.ReadAt(ctx, b, off); err != nil || n != len(b) || !bytes.Equal(b, data[off:off+uint64(len(b))]) {
				t.Errorf("concurrent read %d: n=%d err=%v", i, n, err)
			}
		}(i)
	}
	wg.Wait()
	if err = store.PublishLocal(r.ID, r.Owner, "file:///fixture"); err != nil {
		t.Fatal(err)
	}
	close(backend.changed)
	select {
	case <-s.done:
	case <-ctx.Done():
		t.Fatal("local switch did not complete")
	}
	if err := service.Close(); err != nil {
		t.Fatal(err)
	} // completed content service joins its remote readers
	b := make([]byte, len(data))
	if n, err := oldRun.ReadAt(ctx, b, 0); err != nil || n != len(b) || !bytes.Equal(b, data) {
		t.Fatalf("stable run after switch n=%d err=%v", n, err)
	}
	if err = store.MarkDeleting(r.ID, false); !errors.Is(err, ErrInUse) {
		t.Fatalf("local reader lost protection: %v", err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if err = store.MarkDeleting(r.ID, false); err != nil {
		t.Fatal(err)
	}
}

func TestCancelledReadDrainsWithoutWritingCallerBuffer(t *testing.T) {
	entered, unblock := make(chan struct{}), make(chan struct{})
	store, _, _, r, data := fixtureConfigured(t, func(backend *testBackend) {
		raw := backend.stream.(*testStream)
		raw.read = func(ctx context.Context, b []byte, off uint64) (int, error) {
			if off == 0 {
				close(entered)
				select {
				case <-unblock:
				case <-ctx.Done():
					return 0, ctx.Err()
				}
			}
			return raw.Source.ReadAt(ctx, b, off)
		}
	})
	ctx := boundedContext(t)
	s, err := Open(ctx, store, r.ID, localStream(data))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	readCtx, cancel := context.WithCancel(ctx)
	buffer := bytes.Repeat([]byte{0xcc}, 4096)
	done := make(chan error, 1)
	go func() { _, err := s.ReadAt(readCtx, buffer, 0); done <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("read not sent")
	}
	cancel()
	if err = <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	// A different request must proceed before the cancelled source I/O ends.
	b := make([]byte, 4096)
	if _, err = s.ReadAt(ctx, b, 4096); err != nil || !bytes.Equal(b, data[4096:8192]) {
		t.Fatal(err)
	}
	close(unblock)
	for i := 0; i < MaxPending*2; i++ {
		if _, err = s.ReadAt(ctx, b, 8192); err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(buffer, bytes.Repeat([]byte{0xcc}, 4096)) {
		t.Fatal("receiver wrote an abandoned caller buffer")
	}
}

func TestEOFResolvesCommittedLocalProvider(t *testing.T) {
	store, service, _, r, data := fixture(t)
	ctx := boundedContext(t)
	s, err := Open(ctx, store, r.ID, localStream(data))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = store.PublishLocal(r.ID, r.Owner, "file:///committed"); err != nil {
		t.Fatal(err)
	}
	service.Close() // No SOURCE notification; the record must win over EOF.
	b := make([]byte, 4096)
	if _, err = s.ReadAt(ctx, b, 0); err != nil || !bytes.Equal(b, data[:4096]) {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ReadAt(ctx, b, 0); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Close reconnected: %v", err)
	}
}

func TestCompletedMissingFileNeverContactsUpstream(t *testing.T) {
	store, service, _, r, _ := fixture(t)
	ctx := boundedContext(t)
	if err := store.PublishLocal(r.ID, r.Owner, "file:///missing"); err != nil {
		t.Fatal(err)
	}
	service.Close()
	if _, err := Open(ctx, store, r.ID, func(context.Context, Record) (fetch.Stream, error) { return nil, os.ErrNotExist }); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

func TestRawDeleteCannotAuthorizeAndCannotBypassReaders(t *testing.T) {
	store, service, backend, r, data := fixture(t)
	ctx := boundedContext(t)
	conn, err := net.Dial("unix", service.Provider().Ref)
	if err != nil {
		t.Fatal(err)
	}
	if err = writeFrame(conn, message{Version: Version, Type: "delete", ArtifactID: r.ID}, nil); err != nil {
		t.Fatal(err)
	}
	m, err := readHeader(conn)
	conn.Close()
	if err != nil || m.Type != "error" || backend.deleted.Load() != 0 {
		t.Fatalf("unauthorized delete: %+v %v", m, err)
	}
	s, err := Open(ctx, store, r.ID, localStream(data))
	if err != nil {
		t.Fatal(err)
	}
	if err = store.MarkDeleting(r.ID, false); !errors.Is(err, ErrInUse) {
		t.Fatal(err)
	}
	s.Close()
	// The server may still be returning its reader guard after socket EOF.
	for {
		err = store.MarkDeleting(r.ID, false)
		if err == nil {
			break
		}
		if !errors.Is(err, ErrInUse) {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	r, err = store.Read(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err = Delete(ctx, r); err != nil {
		t.Fatal(err)
	}
	if _, err = Open(ctx, store, r.ID, localStream(data)); !errors.Is(err, ErrDeleted) {
		t.Fatal(err)
	}
}

func TestWireRejectsAmbiguityAndOversizeBeforeBody(t *testing.T) {
	for _, header := range []string{
		`{"type":"read","id":1,"offset":0,"length":1,"version":1}`,
		`{"type":"read","id":1,"offset":0,"length":1,"id":2}`,
		`{"type":"read","id":1,"length":1}`,
		`{"type":"data","id":1,"bytes":262145}`,
		`{"type":"data","id":1,"bytes":0}`,
		`{"type":"read","id":null,"offset":0,"length":1}`,
	} {
		var b bytes.Buffer
		_ = binary.Write(&b, binary.LittleEndian, uint32(len(header)))
		b.WriteString(header)
		if _, err := readHeader(&b); !errors.Is(err, ErrProtocol) {
			t.Errorf("accepted %s: %v", header, err)
		}
	}
}

func TestOwnerAndDeletionCannotBeOverwritten(t *testing.T) {
	store, _, _, r, _ := fixture(t)
	if err := store.MarkDeleting(r.ID, true); !errors.Is(err, ErrInUse) {
		t.Fatal(err)
	}
	if err := store.MarkDeleting(r.ID, false); err != nil {
		t.Fatal(err)
	}
	if err := store.Update(r.ID, r.Owner, func(r *Record) error { r.Error = "late"; return nil }); !errors.Is(err, ErrDeleting) {
		t.Fatal(err)
	}
	if err := store.PublishLocal(r.ID, r.Owner, "file:///late"); !errors.Is(err, ErrDeleting) {
		t.Fatal(err)
	}
	if err := store.FinishDelete(r.ID, r.Owner, func(Record) error { return nil }); err != nil {
		t.Fatal(err)
	}
	latest, err := store.Read(r.ID)
	if err != nil || !latest.Deleted || latest.Provider != nil || latest.Complete {
		t.Fatalf("invalid tombstone: %+v %v", latest, err)
	}
}

// TestRaceReadCancelSwitchAndClose covers shared pending-response ownership,
// source replacement and Close while the receiver is draining cancelled I/O.
func TestRaceReadCancelSwitchAndClose(t *testing.T) {
	store, _, backend, r, data := fixture(t)
	ctx := boundedContext(t)
	s, err := Open(ctx, store, r.ID, localStream(data))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c, cancel := context.WithCancel(ctx)
			if i%2 == 0 {
				cancel()
			}
			defer cancel()
			_, _ = s.ReadAt(c, make([]byte, 4096), uint64(i*4096))
		}(i)
	}
	if err = store.PublishLocal(r.ID, r.Owner, "file:///race"); err != nil {
		t.Fatal(err)
	}
	close(backend.changed)
	s.Close()
	wg.Wait()
}

func TestCanceledOpeningReaderDoesNotPinTask(t *testing.T) {
	entered, ended := make(chan struct{}), make(chan struct{})
	store, _, _, record, data := fixtureConfigured(t, func(backend *testBackend) {
		backend.open = func(ctx context.Context, _ string) (fetch.Stream, Metadata, error) {
			close(entered)
			<-ctx.Done()
			close(ended)
			return nil, Metadata{}, ctx.Err()
		}
	})
	ctx, cancel := context.WithCancel(boundedContext(t))
	defer cancel()
	result := make(chan error, 1)
	go func() {
		source, err := Open(ctx, store, record.ID, localStream(data))
		if source != nil {
			source.Close()
		}
		result <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("OPEN did not enter backend")
	}
	cancel()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("canceled OPEN succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("OPEN ignored cancellation")
	}
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Fatal("disconnected OPEN still owns backend reader")
	}
	deadline := time.Now().Add(time.Second)
	for {
		err := store.MarkDeleting(record.ID, false)
		if errors.Is(err, ErrInUse) && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		break
	}
}

// Every concurrent Close must wait for the same actual local I/O, including
// after an RPC-to-file switch. Cancellation alone is not a drain boundary.
func TestRaceConcurrentCloseJoinsLocalRead(t *testing.T) {
	store, _, _, record, data := fixture(t)
	if err := store.PublishLocal(record.ID, record.Owner, "file:///close-race"); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	source, err := Open(boundedContext(t), store, record.ID, func(context.Context, Record) (fetch.Stream, error) {
		raw, err := sparse.NewSource(bytes.NewReader(data), uint64(len(data)), nil)
		return &testStream{Source: raw, read: func(context.Context, []byte, uint64) (int, error) {
			close(entered)
			<-release
			return 0, io.EOF
		}}, err
	})
	if err != nil {
		t.Fatal(err)
	}
	readDone := make(chan struct{})
	go func() { source.ReadAt(context.Background(), make([]byte, 4096), 0); close(readDone) }()
	<-entered
	closed := make(chan error, 2)
	for range 2 {
		go func() { closed <- source.Close() }()
	}
	select {
	case err := <-closed:
		t.Fatalf("Close returned before the local read drained: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if err := store.MarkDeleting(record.ID, false); !errors.Is(err, ErrInUse) {
		t.Fatalf("Close released the reader guard early: %v", err)
	}
	unblock()
	for range 2 {
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("Close did not join completed local I/O")
		}
	}
	<-readDone
}

type liveLayoutProbe struct {
	fetch.Stream
	calls atomic.Int64
}

func (p *liveLayoutProbe) RunAt(off, limit uint64) (sparse.Run, error) {
	p.calls.Add(1)
	if off != p.Size()-22 || limit != 22 {
		return nil, errors.New("cold region accessed")
	}
	return p.Stream.RunAt(off, limit)
}

func TestLiveFollowerOnlyQueriesRequestedBytesAndReopensLocal(t *testing.T) {
	var p *liveLayoutProbe
	store, service, backend, r, data := fixtureConfigured(t, func(b *testBackend) {
		p = &liveLayoutProbe{Stream: b.stream}
		b.stream = p
	})
	ctx := boundedContext(t)
	s, err := Open(ctx, store, r.ID, localStream(data))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if p.calls.Load() != 0 {
		t.Fatal("follower traversed layout on open")
	}
	off := uint64(len(data) - 22)
	for range 2 {
		run, err := s.RunAtContext(ctx, off, 22)
		if err != nil || run.End() != s.Size() || run.Kind() != sparse.Data {
			t.Fatalf("%v %v", run, err)
		}
	}
	if p.calls.Load() != 1 {
		t.Fatal("missed cached tail")
	}
	if err := store.PublishLocal(r.ID, r.Owner, "file:///fixture"); err != nil {
		t.Fatal(err)
	}
	close(backend.changed)
	select {
	case <-s.done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := service.Close(); err != nil {
		t.Fatal(err)
	}
	run, err := s.RunAtContext(ctx, 0, 33)
	if err != nil || run.End() != 33 || p.calls.Load() != 1 {
		t.Fatalf("local lookup: %v %v", run, err)
	}
}
