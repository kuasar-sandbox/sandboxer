package artifact

import (
	"context"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"os"
	"testing"
)

type memoryHolderFixture struct {
	Runtime *holder.Runtime
	Store   *holder.Store
	done    chan struct{}
	err     error
}

func (f *memoryHolderFixture) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.done:
		return f.err
	}
}
func startMemoryHolderFixture(t *testing.T, s *ProcessStorage, dir string, d memorycheckpoint.Descriptor, file *os.File, snapshotRef, sandboxRef string, saveGate <-chan struct{}) *memoryHolderFixture {
	t.Helper()
	owner, err := resource.NewClientID()
	if err != nil {
		t.Fatal(err)
	}
	if err := memorycheckpoint.CommitManagedObject(dir, owner, d, file, snapshotRef, sandboxRef, "", "", memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: "sid"}}); err != nil {
		t.Fatal(err)
	}
	task, err := s.HolderMemoryTask(dir, owner, d.MemoryID, "local", file)
	if err != nil {
		t.Fatal(err)
	}
	save := task.Save
	task.Save = func(ctx context.Context, source sparse.Source, r holder.Record) (holder.Completion, fetch.Stream, error) {
		if saveGate != nil {
			select {
			case <-saveGate:
			case <-ctx.Done():
				return holder.Completion{}, nil, ctx.Err()
			}
		}
		return save(ctx, source, r)
	}
	store, err := holder.NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := holder.NewRuntime(store, owner, []holder.Task{task}, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.PrepareListener(); err != nil {
		t.Fatal(err)
	}
	if err := runtime.PublishProvider(); err != nil {
		t.Fatal(err)
	}
	f := &memoryHolderFixture{Runtime: runtime, Store: store, done: make(chan struct{})}
	go func() { f.err = runtime.Run(); close(f.done) }()
	return f
}
