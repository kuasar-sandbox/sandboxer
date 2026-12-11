package holder

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

// Shared-memory race: cancellation can release ensure while initialize still
// owns its source. Deletion must join that initialization before cleanup.
func TestRaceDeletionDuringPreparationAndSaveFinishesNormally(t *testing.T) {
	for _, stage := range []string{"metadata", "save", "local"} {
		for _, rpc := range []bool{false, true} {
			name := stage + "/intent-only"
			if rpc {
				name = stage + "/cancel-request"
			}
			t.Run(name, func(t *testing.T) {
				ctx := boundedContext(t)
				store, owner, tasks := runtimeFixture(t, 2)
				entered, release := make(chan struct{}), make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				defer unblock()
				var source *reviewOwnedStream
				prepare := tasks[0].Prepare
				tasks[0].Prepare = func(ctx context.Context) (fetch.Stream, Metadata, error) {
					stream, metadata, err := prepare(ctx)
					if err != nil {
						return nil, metadata, err
					}
					source = &reviewOwnedStream{Stream: stream}
					if stage == "metadata" {
						close(entered)
						<-release
					}
					return source, metadata, nil
				}
				rejectedUpdate := func() error {
					close(entered)
					<-release
					return store.Update("A", owner, func(*Record) error {
						t.Error("update crossed committed deletion")
						return nil
					})
				}
				save := tasks[0].Save
				if stage == "save" {
					tasks[0].Save = func(context.Context, sparse.Source, Record) (Completion, fetch.Stream, error) {
						return Completion{}, nil, rejectedUpdate()
					}
				} else if stage == "local" {
					tasks[0].Save = func(ctx context.Context, s sparse.Source, r Record) (Completion, fetch.Stream, error) {
						completion, local, err := save(ctx, s, r)
						if local != nil {
							local.Close()
						}
						return completion, nil, err
					}
					tasks[0].Local = func(context.Context, Record) (fetch.Stream, error) {
						return nil, rejectedUpdate()
					}
				}
				var cleaned atomic.Int32
				tasks[0].Cleanup = func(Record) error {
					if source == nil || !source.closed.Load() {
						t.Error("cleanup preceded actual source close")
					}
					cleaned.Add(1)
					return nil
				}
				runtime, done := startRuntime(t, store, owner, tasks)
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal("stage did not start")
				}
				if err := store.MarkDeleting("A", false); err != nil {
					t.Fatal(err)
				}
				var deleted chan error
				if rpc {
					deleted = make(chan error, 1)
					go func() { deleted <- runtime.Delete(ctx, "A") }()
					select {
					case <-runtime.objects["A"].ctx.Done():
					case <-ctx.Done():
						t.Fatal("delete did not cancel the active task")
					}
				}
				unblock()
				select {
				case err := <-done:
					if err != nil {
						t.Fatalf("authorized deletion became a task failure: %v", err)
					}
				case <-ctx.Done():
					t.Fatal("deletion did not finish")
				}
				if deleted != nil {
					select {
					case err := <-deleted:
						if err != nil {
							t.Fatal(err)
						}
					case <-ctx.Done():
						t.Fatal("delete request did not join cleanup")
					}
				}
				a, err := store.Read("A")
				if err != nil || !a.Deleted || a.Complete || cleaned.Load() != 1 || source == nil || !source.closed.Load() {
					t.Fatalf("incomplete deletion: %+v cleaned=%d error=%v", a, cleaned.Load(), err)
				}
				b, err := store.Read("B")
				if err != nil || !b.Complete || b.Deleting {
					t.Fatalf("deletion affected retained sibling: %+v %v", b, err)
				}
			})
		}
	}
}

func TestDeletionDoesNotHideUnrelatedPermanentFailure(t *testing.T) {
	for _, failure := range []error{ErrConflict, errors.Join(ErrDeleting, ErrConflict)} {
		t.Run(failure.Error(), func(t *testing.T) {
			ctx := boundedContext(t)
			store, owner, tasks := runtimeFixture(t, 2)
			tasks[0].Save = func(context.Context, sparse.Source, Record) (Completion, fetch.Stream, error) {
				if err := store.MarkDeleting("A", false); err != nil {
					t.Error(err)
				}
				return Completion{}, nil, failure
			}
			runtime, done := startRuntime(t, store, owner, tasks)
			select {
			case err := <-done:
				if !errors.Is(err, ErrConflict) {
					t.Fatalf("permanent failure was hidden: %v", err)
				}
			case <-ctx.Done():
				t.Fatal("permanent failure did not terminate")
			}
			if err := runtime.Delete(ctx, "A"); err != nil {
				t.Fatal(err)
			}
			b, err := store.Read("B")
			if err != nil || !b.Complete {
				t.Fatalf("retained sibling did not complete: %+v %v", b, err)
			}
		})
	}
}

func TestDeletionErrorWithoutIntentStillFails(t *testing.T) {
	ctx := boundedContext(t)
	store, owner, tasks := runtimeFixture(t, 1)
	tasks[0].Prepare = func(context.Context) (fetch.Stream, Metadata, error) {
		return nil, Metadata{}, ErrDeleting
	}
	_, done := startRuntime(t, store, owner, tasks)
	select {
	case err := <-done:
		if !errors.Is(err, ErrDeleting) {
			t.Fatalf("missing deletion intent was ignored: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("missing deletion intent caused an endless retry")
	}
}
