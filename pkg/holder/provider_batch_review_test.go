package holder

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

func TestProviderPublicationKeepsRetainedBatchReadable(t *testing.T) {
	// Exercise both map orders and both benign deletion states. B must be
	// readable over the real provider while its local save remains blocked.
	for _, deleted := range []bool{false, true} {
		for i := 0; i < 16; i++ {
			t.Run(fmt.Sprintf("deleted=%t/%d", deleted, i), func(t *testing.T) {
				ctx := boundedContext(t)
				store, owner, tasks := runtimeFixture(t, 2)
				tasks[0].Prepare = func(context.Context) (fetch.Stream, Metadata, error) {
					t.Error("deleted A activated its source")
					return nil, Metadata{}, ErrDeleted
				}
				entered, release := make(chan struct{}), make(chan struct{})
				save := tasks[1].Save
				tasks[1].Save = func(ctx context.Context, s sparse.Source, r Record) (Completion, fetch.Stream, error) {
					close(entered)
					select {
					case <-release:
						return save(ctx, s, r)
					case <-ctx.Done():
						return Completion{}, nil, ctx.Err()
					}
				}
				runtime, err := NewRuntime(store, owner, tasks, false)
				if err != nil {
					t.Fatal(err)
				}
				defer runtime.AbortStartup()
				if err = runtime.PrepareListener(); err != nil {
					t.Fatal(err)
				}
				if err = store.MarkDeleting("A", false); err != nil {
					t.Fatal(err)
				}
				if deleted {
					if err = store.FinishDelete("A", owner, tasks[0].Cleanup); err != nil {
						t.Fatal(err)
					}
				}
				err = runtime.PublishProvider()
				if !errors.Is(err, ErrDeleting) && !errors.Is(err, ErrDeleted) {
					t.Fatalf("publication: %v", err)
				}
				done := make(chan error, 1)
				go func() { done <- runtime.Run() }()
				defer func() {
					close(release)
					select {
					case err := <-done:
						if err != nil {
							t.Error(err)
						}
					case <-ctx.Done():
						t.Error("batch did not finish")
					}
				}()
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal("B never started saving")
				}
				record, err := store.Read("B")
				if err != nil || record.Complete {
					t.Fatalf("B completed before read: %+v %v", record, err)
				}
				source, err := Open(ctx, store, "B", tasks[1].Local)
				if err != nil {
					t.Fatalf("retained B unavailable before localization: %v", err)
				}
				defer source.Close()
				b := make([]byte, len("fixed-content-B"))
				if n, err := source.ReadAt(ctx, b, 0); err != nil || n != len(b) || string(b) != "fixed-content-B" {
					t.Fatalf("B content: %q %d %v", b, n, err)
				}
			})
		}
	}
}

func TestProviderPublicationDoesNotMaskOtherErrorsWithDeletion(t *testing.T) {
	for i := 0; i < 16; i++ {
		store, owner, tasks := runtimeFixture(t, 2)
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
		// B's owner no longer matches this publisher; a benign error for A
		// must never cause the CLI to ignore this ownership failure.
		if err = store.gate(func() error {
			r, err := store.Read("B")
			if err != nil {
				return err
			}
			r.Owner = "00000000000000000000000000000000"
			return store.write(r)
		}); err != nil {
			t.Fatal(err)
		}
		err = runtime.PublishProvider()
		runtime.AbortStartup()
		if !errors.Is(err, ErrStale) || errors.Is(err, ErrDeleting) || errors.Is(err, ErrDeleted) {
			t.Fatalf("non-deletion publication error was masked: %v", err)
		}
	}
}
