package holder

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

type reviewOwnedStream struct {
	fetch.Stream
	closed atomic.Bool
}

func (s *reviewOwnedStream) Close() error { s.closed.Store(true); return s.Stream.Close() }

func TestPreparedSourceSurvivesMetadataPublicationFailure(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires directory write denial")
	}
	store, owner, tasks := runtimeFixture(t, 1)
	ctx := boundedContext(t)
	var prepares atomic.Int32
	prepared := make(chan struct{})
	var source *reviewOwnedStream
	prepare := tasks[0].Prepare
	tasks[0].Prepare = func(ctx context.Context) (fetch.Stream, Metadata, error) {
		prepares.Add(1)
		stream, m, err := prepare(ctx)
		source = &reviewOwnedStream{Stream: stream}
		if err == nil {
			err = os.Chmod(store.records, 0500)
		}
		close(prepared)
		return source, m, err
	}
	_, done := startRuntime(t, store, owner, tasks)
	defer os.Chmod(store.records, 0700)
	<-prepared
	time.Sleep(1100 * time.Millisecond)
	if source.closed.Load() || prepares.Load() != 1 {
		t.Fatal("temporary metadata failure discarded the owned source")
	}
	if err := os.Chmod(store.records, 0700); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if prepares.Load() != 1 {
		t.Fatal("source was reconstructed")
	}
}

func TestCompletedObjectCanBeCollectedWhileBatchContinues(t *testing.T) {
	ctx := boundedContext(t)
	store, owner, tasks := runtimeFixture(t, 2)
	entered, release := make(chan struct{}), make(chan struct{})
	var unblock sync.Once
	defer unblock.Do(func() { close(release) })
	save := tasks[1].Save
	tasks[1].Save = func(ctx context.Context, s sparse.Source, r Record) (Completion, fetch.Stream, error) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
			return Completion{}, nil, ctx.Err()
		}
		return save(ctx, s, r)
	}
	tasks[0].Cleanup = store.CleanupOwned
	runtime, done := startRuntime(t, store, owner, tasks)
	<-entered
	<-runtime.objects["A"].finished
	workspace, err := store.Workspace("A", owner)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "owned"), []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	// Opening/reading B still works while GC physically removes A.
	b, err := Open(ctx, store, "B", tasks[1].Local)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if err := store.MarkDeleting("A", false); err != nil {
		t.Fatal(err)
	}
	if err := store.ExecuteDeletion(ctx, "A"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(workspace); !os.IsNotExist(err) {
		t.Fatalf("physical deletion incomplete: %v", err)
	}
	data := make([]byte, 4)
	if _, err := b.ReadAt(ctx, data, 0); err != nil || string(data) != "fixe" {
		t.Fatalf("B stopped serving: %q %v", data, err)
	}
	b.Close()
	unblock.Do(func() { close(release) })
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestOpenCompletionAuthenticatesFirstScopeOnEOF(t *testing.T) {
	for _, redirect := range []bool{false, true} {
		for _, initial := range []string{"", "fixed"} {
			t.Run(initial+map[bool]string{false: "-eof", true: "-redirect"}[redirect], func(t *testing.T) {
				store, owner, tasks := runtimeFixture(t, 1)
				r := tasks[0].Record
				r.Origin.Scope = initial
				if err := store.Create(r); err != nil {
					t.Fatal(err)
				}
				p, err := resource.IdentifyProcess(os.Getpid())
				if err != nil {
					t.Fatal(err)
				}
				provider := Provider{Ref: "@kuasar.holder." + owner, Peer: &p}
				listener, err := net.ListenUnix("unix", &net.UnixAddr{Net: "unix", Name: provider.Ref})
				if err != nil {
					t.Fatal(err)
				}
				defer listener.Close()
				if err = store.Update(r.ID, owner, func(r *Record) error { r.Provider = &provider; return nil }); err != nil {
					t.Fatal(err)
				}
				server := make(chan error, 1)
				go func() {
					conn, err := listener.AcceptUnix()
					if err != nil {
						server <- err
						return
					}
					defer conn.Close()
					_, err = readHeader(conn)
					if err == nil {
						err = store.BindScope(r.ID, owner, "fixed")
					}
					if err == nil {
						_, m, prepareErr := tasks[0].Prepare(context.Background())
						err = prepareErr
						if err == nil {
							err = store.Update(r.ID, owner, func(r *Record) error { r.Metadata = &m; return nil })
						}
					}
					if err == nil {
						err = store.Commit(r.ID, owner, Completion{Ref: "file:///A"})
					}
					if err == nil && redirect {
						err = writeFrame(conn, message{Type: "source", Provider: &Provider{Ref: "file:///A"}}, nil)
					}
					server <- err
				}()
				ctx := boundedContext(t)
				source, err := Open(ctx, store, r.ID, tasks[0].Local)
				if err != nil {
					t.Fatal(err)
				}
				defer source.Close()
				data := make([]byte, 4)
				if _, err = source.ReadAt(ctx, data, 0); err != nil || string(data) != "fixe" {
					t.Fatalf("%q %v", data, err)
				}
				if err = <-server; err != nil {
					t.Fatal(err)
				}
			})
		}
	}
	if activatedOrigin(Origin{Kind: "live", Binding: "a", Scope: "fixed"}, Origin{Kind: "live", Binding: "a", Scope: "changed"}) {
		t.Fatal("changed authenticated scope accepted")
	}
	if activatedOrigin(Origin{Kind: "live", Binding: "a"}, Origin{Kind: "live", Binding: "b", Scope: "fixed"}) {
		t.Fatal("different binding accepted")
	}
}

func TestFDBindingsHaveIndependentIdentity(t *testing.T) {
	store, _, _ := runtimeFixture(t, 0)
	a, err := store.Binding("a", "fd", "customer", true)
	if err != nil {
		t.Fatal(err)
	}
	b, err := store.Binding("b", "fd", "customer", true)
	if err != nil {
		t.Fatal(err)
	}
	if a.ID == b.ID {
		t.Fatal("independent connected sources merged")
	}
	if err = store.BindSourceScope(a.ID, "scope-a"); err != nil {
		t.Fatal(err)
	}
	if err = store.BindSourceScope(b.ID, "scope-b"); err != nil {
		t.Fatal(err)
	}
	again, err := store.Binding("a", "fd", "customer", true)
	if err != nil || again.ID != a.ID || again.Scope != "scope-a" {
		t.Fatalf("same source cannot reconnect: %+v %v", again, err)
	}
}

func TestMetadataNoOpStillChecksDeletionAndOwner(t *testing.T) {
	store, owner, tasks := runtimeFixture(t, 1)
	r := tasks[0].Record
	_, m, err := tasks[0].Prepare(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	r.Metadata = &m
	if err = store.Create(r); err != nil {
		t.Fatal(err)
	}
	if err = store.MarkDeleting(r.ID, false); err != nil {
		t.Fatal(err)
	}
	if err = store.Update(r.ID, owner, func(*Record) error { return nil }); !errors.Is(err, ErrDeleting) {
		t.Fatal(err)
	}
}

var _ io.Closer = (*reviewOwnedStream)(nil)

func TestDeletionBeforeProviderPublicationDrainsWithoutSource(t *testing.T) {
	store, owner, tasks := runtimeFixture(t, 1)
	tasks[0].Prepare = func(context.Context) (fetch.Stream, Metadata, error) {
		t.Error("deleted source activated")
		return nil, Metadata{}, ErrDeleted
	}
	runtime, err := NewRuntime(store, owner, tasks, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = runtime.PrepareListener(); err != nil {
		t.Fatal(err)
	}
	if err = store.MarkDeleting("A", false); err != nil {
		t.Fatal(err)
	}
	if err = runtime.PublishProvider(); !errors.Is(err, ErrDeleting) {
		t.Fatalf("publication: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- runtime.Run() }()
	select {
	case err = <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-boundedContext(t).Done():
		t.Fatal("pre-publication deletion did not drain")
	}
	record, err := store.Read("A")
	if err != nil || !record.Deleted || record.Provider != nil {
		t.Fatalf("incomplete deletion: %+v %v", record, err)
	}
	if err = store.ExecuteDeletion(context.Background(), "A"); err != nil {
		t.Fatalf("writer retained: %v", err)
	}
}

func TestHolderWirePreservesSourceErrorCategories(t *testing.T) {
	for _, tc := range []struct {
		source error
		code   string
		target error
	}{
		{os.ErrNotExist, "NOT_FOUND", ErrNotFound},
		{&live.ArtifactError{Code: "NOT_FOUND"}, "NOT_FOUND", ErrNotFound},
		{&live.ArtifactError{Code: "INTEGRITY"}, "INTEGRITY", ErrIntegrity},
		{ErrIntegrity, "INTEGRITY", ErrIntegrity},
		{&live.ArtifactError{Code: "RANGE"}, "RANGE", ErrRange},
		{live.ErrScopeChanged, "STALE", ErrStale},
		{live.ErrNewConnection, "UNAVAILABLE", ErrUnavailable},
		{live.ErrAuthentication, "CONFLICT", ErrConflict},
		{live.ErrProtocol, "PROTOCOL", ErrProtocol},
	} {
		if got := errorCode(tc.source); got != tc.code {
			t.Errorf("%v: %s", tc.source, got)
		}
		if !errors.Is(codeError(tc.code), tc.target) {
			t.Errorf("%s lost its identity", tc.code)
		}
	}
	if errorCode(os.ErrPermission) != "IO" {
		t.Fatal("ordinary storage failure reclassified")
	}
}
