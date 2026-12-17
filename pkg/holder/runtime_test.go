package holder

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

func runtimeFixture(t *testing.T, count int) (*Store, string, []Task) {
	t.Helper()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	owner, err := resource.NewClientID()
	if err != nil {
		t.Fatal(err)
	}
	var tasks []Task
	for i := 0; i < count; i++ {
		id := string(rune('A' + i))
		data := []byte("fixed-content-" + id)
		m := Metadata{Role: "overlay", Entry: "overlay", Size: uint64(len(data)), PayloadSize: uint64(len(data))}
		local := localStream(data)
		tasks = append(tasks, Task{Record: Record{Version: Version, ID: id, Owner: owner, Origin: Origin{Kind: "live", Ref: liveRef(t, id), Binding: "bound-scope"}}, Prepare: func(ctx context.Context) (fetch.Stream, Metadata, error) {
			stream, err := local(ctx, Record{})
			return stream, m, err
		}, Save: func(ctx context.Context, _ sparse.Source, _ Record) (Completion, fetch.Stream, error) {
			stream, err := local(ctx, Record{})
			return Completion{Ref: "file:///" + id}, stream, err
		}, Local: local, Cleanup: func(Record) error { return nil }})
	}
	return store, owner, tasks
}
func startRuntime(t *testing.T, store *Store, owner string, tasks []Task) (*Runtime, <-chan error) {
	t.Helper()
	r, err := NewRuntime(store, owner, tasks, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.PrepareListener(); err != nil {
		t.Fatal(err)
	}
	if err = r.PublishProvider(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- r.Run() }()
	return r, done
}

func TestCommitRetryDoesNotRepeatSave(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires directory permission denial")
	}
	ctx := boundedContext(t)
	store, owner, tasks := runtimeFixture(t, 1)
	var saves atomic.Int32
	saved := make(chan struct{})
	original := tasks[0].Save
	tasks[0].Save = func(ctx context.Context, s sparse.Source, r Record) (Completion, fetch.Stream, error) {
		saves.Add(1)
		done, local, err := original(ctx, s, r)
		if err != nil {
			return done, local, err
		}
		if err = os.Chmod(store.records, 0500); err != nil {
			t.Error(err)
		}
		close(saved)
		return done, local, nil
	}
	_, done := startRuntime(t, store, owner, tasks)
	defer os.Chmod(store.records, 0700)
	select {
	case <-saved:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Wait beyond the retry interval while record replacement is denied.
	time.Sleep(1100 * time.Millisecond)
	if saves.Load() != 1 {
		t.Fatalf("download repeated %d times", saves.Load())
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
	r, err := store.Read("A")
	if err != nil || !r.Complete || saves.Load() != 1 {
		t.Fatalf("commit=%+v saves=%d err=%v", r, saves.Load(), err)
	}
}

func TestDeleteJoinsActualIOAndDoesNotBlockAnotherObject(t *testing.T) {
	ctx := boundedContext(t)
	store, owner, tasks := runtimeFixture(t, 2)
	entered, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	tasks[0].Save = func(ctx context.Context, _ sparse.Source, _ Record) (Completion, fetch.Stream, error) {
		close(entered)
		<-ctx.Done()
		close(cancelled)
		<-release
		return Completion{}, nil, ctx.Err()
	}
	var cleaned atomic.Bool
	tasks[0].Cleanup = func(Record) error { cleaned.Store(true); return nil }
	r, done := startRuntime(t, store, owner, tasks)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := store.MarkDeleting("A", false); err != nil {
		t.Fatal(err)
	}
	deleted := make(chan error, 1)
	go func() { deleted <- r.Delete(ctx, "A") }()
	select {
	case <-cancelled:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if cleaned.Load() {
		t.Fatal("cleanup ran before actual I/O joined")
	}
	for {
		b, err := store.Read("B")
		if err == nil && b.Complete {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("B was blocked by A's I/O")
		case <-time.After(time.Millisecond):
		}
	}
	select {
	case err := <-deleted:
		t.Fatalf("delete returned before I/O end: %v", err)
	default:
	}
	close(release)
	select {
	case err := <-deleted:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	a, err := store.Read("A")
	if err != nil || !a.Deleted || !cleaned.Load() {
		t.Fatalf("delete incomplete: %+v %v", a, err)
	}
}

func TestPermanentFailureDoesNotCancelOtherObjects(t *testing.T) {
	ctx := boundedContext(t)
	store, owner, tasks := runtimeFixture(t, 2)
	tasks[0].Prepare = func(context.Context) (fetch.Stream, Metadata, error) { return nil, Metadata{}, ErrConflict }
	_, done := startRuntime(t, store, owner, tasks)
	select {
	case err := <-done:
		if !errors.Is(err, ErrConflict) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	b, err := store.Read("B")
	if err != nil || !b.Complete {
		t.Fatalf("B abandoned: %+v %v", b, err)
	}
}

func TestExistingCompleteHasNoUpstreamOrListener(t *testing.T) {
	ctx := boundedContext(t)
	store, owner, tasks := runtimeFixture(t, 1)
	_, done := startRuntime(t, store, owner, tasks)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	tasks[0].Prepare = func(context.Context) (fetch.Stream, Metadata, error) {
		t.Error("reopened completed upstream")
		return nil, Metadata{}, ErrConflict
	}
	next, err := NewRuntime(store, owner, tasks, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = next.PrepareListener(); err != nil || next.Provider() != nil || next.Local != 1 || next.Pending != 0 {
		t.Fatalf("unexpected reuse: %+v %v", next, err)
	}
	if err = next.Run(); err != nil {
		t.Fatal(err)
	}
}

func TestClaimConflictHasNoPartialRecordChanges(t *testing.T) {
	store, owner, tasks := runtimeFixture(t, 2)
	claim, err := store.Claim([]Record{tasks[1].Record}, false)
	if err != nil {
		t.Fatal(err)
	}
	claim.Close()
	tasks[1].Record.Origin.Binding = "different"
	if _, err = store.Claim([]Record{tasks[0].Record, tasks[1].Record}, false); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if _, err = store.Read(tasks[0].Record.ID); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial A claim under %s: %v", owner, err)
	}
	if _, err = os.Stat(filepath.Join(store.records, "metadata.lock")); err != nil {
		t.Fatal(err)
	}
}

func TestOfflineDeletionRemovesOnlyRecordedWorkspace(t *testing.T) {
	store, owner, tasks := runtimeFixture(t, 1)
	claim, err := store.Claim([]Record{tasks[0].Record}, false)
	if err != nil {
		t.Fatal(err)
	}
	workspace, err := store.Workspace("A", owner)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(workspace, "partial"), []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	unknown := filepath.Join(store.Directory, "unrelated")
	if err = os.WriteFile(unknown, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = store.MarkDeleting("A", false); err != nil {
		t.Fatal(err)
	}
	if err = store.RecoverDeletion("A", store.CleanupOwned); !errors.Is(err, ErrInUse) {
		t.Fatal(err)
	}
	claim.Close()
	if err = store.RecoverDeletion("A", store.CleanupOwned); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(workspace); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if body, err := os.ReadFile(unknown); err != nil || string(body) != "keep" {
		t.Fatal("deleted an unowned file", err)
	}
	if _, err = store.Claim([]Record{tasks[0].Record}, false); !errors.Is(err, ErrDeleted) {
		t.Fatalf("automatic resurrection: %v", err)
	}
	newOwner, _ := resource.NewClientID()
	tasks[0].Record.Owner = newOwner
	claim, err = store.Claim([]Record{tasks[0].Record}, true)
	if err != nil {
		t.Fatal(err)
	}
	defer claim.Close()
	if err = store.Update("A", owner, func(r *Record) error { r.Error = "late old owner"; return nil }); !errors.Is(err, ErrStale) {
		t.Fatal(err)
	}
}

func TestInvalidLocalLayoutCannotPublishCompletion(t *testing.T) {
	store, owner, tasks := runtimeFixture(t, 1)
	tasks[0].Save = func(ctx context.Context, _ sparse.Source, _ Record) (Completion, fetch.Stream, error) {
		wrong, err := localStream([]byte("wrong-size"))(ctx, Record{})
		return Completion{Ref: "file:///wrong"}, wrong, err
	}
	_, done := startRuntime(t, store, owner, tasks)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("accepted mismatched local layout")
		}
	case <-time.After(time.Second):
		t.Fatal("invalid output did not terminate")
	}
	record, err := store.Read("A")
	if err != nil {
		t.Fatal(err)
	}
	if record.Complete || record.LocalRef != "" {
		t.Fatalf("published invalid output: %+v", record)
	}
}

type coverageOnlyDisk struct {
	fetch.Stream
	p byte
}

func (d *coverageOnlyDisk) PresenceBitmap(context.Context) ([]byte, error) {
	return []byte{d.p}, nil
}
func (*coverageOnlyDisk) RunAt(uint64, uint64) (sparse.Run, error) {
	return nil, errors.New("disk lookup during startup or handoff")
}

func TestDiskHandoffKeepsOriginalCoverage(t *testing.T) {
	ctx := context.Background()
	origin := Origin{Kind: "disk"}
	raw, err := localStream(make([]byte, 2*diskPageSize))(ctx, Record{})
	if err != nil {
		t.Fatal(err)
	}
	disk := &coverageOnlyDisk{Stream: raw, p: 1}
	stable, err := newHolderStream(ctx, origin, Metadata{Size: disk.Size(), PayloadSize: disk.Size()}, disk)
	if err != nil {
		t.Fatal(err)
	}
	defer stable.Close()
	if err = equalHolderLayout(ctx, origin, stable, disk); err != nil {
		t.Fatal(err)
	}
	// Simulate a nested switch. The new view must still be compared to
	// captured evidence even when both readers now return the same bitmap.
	disk.p = 2
	if err = equalHolderLayout(ctx, origin, stable, disk); !errors.Is(err, ErrConflict) {
		t.Fatalf("coverage mismatch: %v", err)
	}
	if err = equalHolderLayout(ctx, origin, stable, raw); !errors.Is(err, ErrConflict) {
		t.Fatalf("missing coverage: %v", err)
	}
}
