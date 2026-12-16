package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

func TestCheckpointHolderServesBeforeReplayAndReleasesWriter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	directory := t.TempDir()
	owner, err := diffstore.LockDirectory(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	_, portable := publishPortable(t, "")
	portable, err = portable.Checkpointed("")
	if err != nil {
		t.Fatal(err)
	}
	baseID := DiffCheckpointBaseID(portable.Boot.Root)
	path := filepath.Join(directory, "diffs", "root.diff")
	disk, err := diffstore.OpenDisk(path, nil, diffstore.DiffInit{CreateSize: 4 * 4096}, diffstore.WithCheckpoint("root", baseID))
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	if err = disk.WaitMaterialized(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = disk.WriteAt(bytes.Repeat([]byte{'a'}, 4096), 0); err != nil {
		t.Fatal(err)
	}
	if err = disk.Discard(4096, 4096); err != nil {
		t.Fatal(err)
	}
	frozen, err := disk.FreezeCheckpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	committed := false
	defer func() {
		if committed {
			frozen.ReleaseProducer()
		} else {
			frozen.Abort()
		}
	}()
	gid, err := resource.NewClientID()
	if err != nil {
		t.Fatal(err)
	}
	producer, err := resource.IdentifyProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	data, err := checkpoint.Identify(frozen.Data)
	if err != nil {
		t.Fatal(err)
	}
	dirty, err := checkpoint.Identify(frozen.Pages.File)
	if err != nil {
		t.Fatal(err)
	}
	d := checkpoint.Disk{ID: checkpoint.DiskID(gid, "root"), Name: "root", Role: "overlay", Info: frozen.Info, Generation: frozen.Generation, Data: data, Dirty: dirty}
	g := checkpoint.Manifest{Version: 1, ID: gid, CheckpointID: "C1", Generation: sandboxfile.NewFrozenGeneration(), SandboxRef: "frozen-E", DirectoryIdentity: owner.Identity, Producer: producer, Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: "sid"}}, Disks: []checkpoint.Disk{d}}
	cp := &sandboxfile.Checkpoint{Version: 3, CheckpointID: g.CheckpointID, Generation: g.Generation, Holder: gid, Root: sandboxfile.CheckpointDisk{DiffID: "root"}}
	descriptor, err := sandboxfile.BuildCheckpointSource(ctx, portable, cp)
	if err != nil {
		t.Fatal(err)
	}
	sink := snapshot.NewFileSink(directory, "fixture", nil, false, nil)
	defer sink.Close()
	var sourcePath string
	g.SandboxRef, sourcePath, err = sink.AbsorbSandbox(ctx, descriptor)
	if err == nil {
		err = sink.CommitSandbox(ctx, g.SandboxRef, sourcePath)
	}
	if err != nil {
		t.Fatal(err)
	}
	if err = checkpoint.Commit(directory, g); err != nil {
		t.Fatal(err)
	}
	committed = true
	frozen.Commit()
	dirFD, err := owner.Duplicate()
	if err != nil {
		t.Fatal(err)
	}
	defer dirFD.Close()
	storage, err := NewProcessStorage(plaintextRefConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	tasks, cleanup, err := storage.HolderCheckpointTasks(ctx, directory, gid, gid, "local", CheckpointInputs{Directory: dirFD, Disks: map[string]CheckpointDiskFiles{"root": {Data: frozen.Data, Lock: frozen.Lock, Dirty: frozen.Pages.File}}})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	gate := make(chan struct{})
	entered := make(chan struct{})
	save := tasks[0].Save
	tasks[0].Save = func(ctx context.Context, s sparse.Source, r holder.Record) (holder.Completion, fetch.Stream, error) {
		close(entered)
		select {
		case <-gate:
		case <-ctx.Done():
			return holder.Completion{}, nil, ctx.Err()
		}
		return save(ctx, s, r)
	}
	held := &checkpointHeldRead{entered: make(chan struct{}), release: make(chan struct{})}
	unblockRead := sync.OnceFunc(func() { close(held.release) })
	defer unblockRead()
	prepare := tasks[0].Prepare
	tasks[0].Prepare = func(ctx context.Context) (fetch.Stream, holder.Metadata, error) {
		source, metadata, err := prepare(ctx)
		if err != nil {
			return nil, metadata, err
		}
		held.Stream = source
		return held, metadata, nil
	}
	store, err := holder.NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := holder.NewRuntime(store, gid, tasks, false)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.AbortStartup()
	if err = runtime.PrepareSources(ctx); err != nil {
		t.Fatal(err)
	}
	if err = runtime.PrepareListener(); err != nil {
		t.Fatal(err)
	}
	if err = runtime.PublishProvider(); err != nil {
		t.Fatal(err)
	}
	if err = frozen.ReleaseProducer(); err != nil {
		t.Fatal(err)
	}
	owner.Close()
	dirFD.Close()
	done := make(chan error, 1)
	go func() { done <- runtime.Run() }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("save did not enter")
	}
	view, err := storage.openCheckpointMember(ctx, directory, g, d)
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	checkCoverage := func(v *diffstore.View) {
		t.Helper()
		p, err := v.PresenceBitmap(ctx)
		if err != nil || !bytes.Equal(p, []byte{3}) {
			t.Fatalf("disk coverage %x: %v", p, err)
		}
	}
	checkCoverage(view)
	if n := held.queries.Load(); n != 0 {
		t.Fatalf("preparation and opening enumerated %d disk runs", n)
	}
	pins := &PinnedDiffCheckpoints{Root: view}
	content := pins.content(ctx, view)
	defer content.close()
	prepared, err := content.PrepareTarStream(ctx, "overlay")
	if err != nil {
		t.Fatal(err)
	}
	plan, err := prepared.Plan(ctx)
	if err != nil {
		t.Fatal(err)
	}
	identity := liveDiffIdentity(g.Generation, g.CheckpointID, view)
	if identity.Anchor == "" {
		t.Fatal("preparing disk has no Live identity")
	}
	check := func() {
		t.Helper()
		p := make([]byte, 3*4096)
		if _, err := view.ReadAt(ctx, p, 0); err != nil {
			t.Fatal(err)
		}
		if p[0] != 'a' || !bytes.Equal(p[4096:], make([]byte, 2*4096)) {
			t.Fatal("frozen values changed")
		}
		for i, kind := range []sparse.RunKind{sparse.Data, sparse.Zero, sparse.Hole} {
			r, err := view.RunAt(uint64(i*4096), 4096)
			if err != nil || r.Kind() != kind {
				t.Fatal("wrong Upper layout", err)
			}
		}
	}
	check()
	state, err := g.State(directory)
	if err != nil || !state.Readable || state.DisksLocal || state.AllLocal {
		t.Fatal("incorrect preparing state", state, err)
	}
	if other, err := diffstore.Open(path, diffstore.Options{}); !errors.Is(err, diffstore.ErrBusy) {
		if other != nil {
			other.Close()
		}
		t.Fatal("holder did not retain writer", err)
	}
	// Exercise the same frozen descriptor through ordinary and Live publication
	// before any disk replay, retaining the original Live reference across takeover.
	checkLive, closeLive := checkpointHolderPublication(t, ctx, storage, sourcePath)
	defer closeLive()
	checkLive()
	reader, _, err := runtime.Open(ctx, d.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	held.armed.Store(true)
	readDone := make(chan error, 1)
	go func() {
		data := make([]byte, 4096)
		_, err := reader.ReadAt(ctx, data, 0)
		if err == nil && !bytes.Equal(data, bytes.Repeat([]byte{'a'}, 4096)) {
			err = errors.New("draining read lost its frozen source")
		}
		readDone <- err
	}()
	select {
	case <-held.entered:
	case <-ctx.Done():
		t.Fatal("old-backend read did not enter", ctx.Err())
	}
	close(gate)
	select {
	case <-runtime.Changed(d.ID):
	case <-ctx.Done():
		t.Fatal("disk did not localize while reader remained attached", ctx.Err())
	}
	state, err = g.State(directory)
	if err != nil || !state.DisksLocal || !state.AllLocal {
		t.Fatal("disk completion withheld by a draining reader", state, err)
	}
	select {
	case err := <-done:
		t.Fatal("holder exited before its pending reader switched", err)
	default:
	}
	// Writer ownership must be available before H1 finishes draining readers.
	var nextOwner *diffstore.DirectoryOwner
	for {
		nextOwner, err = diffstore.LockDirectory(directory)
		if !errors.Is(err, diffstore.ErrBusy) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("draining reader blocked successor ownership", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	defer nextOwner.Close()
	writer, err := diffstore.Open(path, diffstore.Options{DiffID: "root", BaseID: baseID})
	if err != nil {
		t.Fatal("completed disk held writer", err)
	}
	defer writer.Close()
	if !writer.CanResume("C1") {
		t.Fatal("completed head not resumable")
	}
	if _, err = writer.WriteAt(bytes.Repeat([]byte{'b'}, 4096), 0); err != nil {
		t.Fatal(err)
	}
	checkLive()
	unblockRead()
	if err := <-readDone; err != nil {
		t.Fatal(err)
	}
	reader.Close()
	select {
	case err = <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("save failed to drain readers")
	}
	check()
	// A plan borrowed before replay must still encode the original sparse
	// payload after the Holder switches backends and its successor writes.
	var fromPlan, measured bytes.Buffer
	if err := plan.WriteTo(ctx, &fromPlan); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tarstream.WriteTo(ctx, &measured, "overlay", view); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(fromPlan.Bytes(), measured.Bytes()) {
		t.Fatal("prepared carrier changed across Holder replay")
	}
	state, err = g.State(directory)
	if err != nil || !state.AllLocal || !state.DisksLocal {
		t.Fatal("incorrect completed state", state, err)
	}
	later, err := storage.openCheckpointMember(ctx, directory, g, d)
	if err != nil {
		t.Fatal(err)
	}
	defer later.Close()
	checkCoverage(later)
	if got := liveDiffIdentity(g.Generation, g.CheckpointID, later); got != identity {
		t.Fatal("Live identity changed at local switch")
	}
	checkLive()
	// A missing completion record can be reconstructed without any inherited FDs.
	r, err := store.Read(d.ID)
	if err != nil {
		t.Fatal(err)
	}
	var version checkpoint.DiskVersion
	if err = json.Unmarshal(r.Evidence, &version); err != nil || version.Generation == 0 {
		t.Fatal("missing physical evidence", err)
	}
}

func checkpointHolderPublication(t *testing.T, ctx context.Context, storage *ProcessStorage, sourcePath string) (func(), func()) {
	t.Helper()
	output := t.TempDir()
	publisher, err := NewPublisher(storage, PublicationTarget{Kind: PublicationDirectory, Directory: output}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	result, err := publisher.PublishFrozen(ctx, FrozenPublishSource{Reference: sourcePath}, RewriteOptions{})
	closeErr := publisher.Close()
	if err != nil || closeErr != nil {
		t.Fatal("publish while replay blocked", err, closeErr)
	}
	ref, err := manifest.ParseRef(result.Ref)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := storage.OpenFile(ctx, filepath.Join(output, ref.Path), ref)
	if err != nil {
		t.Fatal(err)
	}
	root, err := sandboxfile.Open(ctx, stream)
	if err != nil {
		stream.Close()
		t.Fatal(err)
	}
	data := make([]byte, 3*4096)
	_, err = root.Payload.ReadAt(ctx, data, 0)
	if err != nil || root.Checkpoint != nil || data[0] != 'a' || !bytes.Equal(data[4096:], make([]byte, 2*4096)) {
		t.Fatal("ordinary publication lost the frozen version", err)
	}
	root.Close()
	livePublisher, err := NewPublisher(storage, PublicationTarget{Kind: PublicationLive}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := livePublisher.PlanLive(ctx, FrozenPublishSource{Reference: sourcePath}, RewriteOptions{})
	if err != nil {
		livePublisher.Close()
		t.Fatal("Live publication while replay blocked", err)
	}
	key := [32]byte{1}
	server, err := plan.Server(key, 1)
	if err != nil {
		plan.Close()
		livePublisher.Close()
		t.Fatal(err)
	}
	serverConn, clientConn := net.Pipe()
	serveCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); server.ServeConn(serveCtx, serverConn) }()
	client, err := live.NewSession(ctx, clientConn, key, nil)
	if err != nil {
		cancel()
		clientConn.Close()
		plan.Close()
		livePublisher.Close()
		t.Fatal(err)
	}
	original := plan.Report.SandboxRef
	check := func() {
		t.Helper()
		source, err := client.Open(ctx, original, false)
		if err != nil {
			t.Fatal(err)
		}
		defer source.Close()
		body, err := readPublishSource(ctx, source)
		if err != nil {
			t.Fatal(err)
		}
		root := openRecordedSandbox(t, body)
		defer root.Close()
		data := make([]byte, 3*4096)
		if _, err = root.Payload.ReadAt(ctx, data, 0); err != nil || root.Checkpoint != nil || data[0] != 'a' || !bytes.Equal(data[4096:], make([]byte, 2*4096)) {
			t.Fatal("original Live reference lost frozen data", err)
		}
	}
	return check, func() { client.Close(); cancel(); <-done; plan.Close(); livePublisher.Close() }
}

// Hold one in-flight read on the old source across SwitchLocal, preserving the
// underlying completion hook that releases frozen mappings after readers drain.
type checkpointHeldRead struct {
	fetch.Stream
	queries          atomic.Int64
	armed            atomic.Bool
	entered, release chan struct{}
}

func (r *checkpointHeldRead) PresenceBitmap(ctx context.Context) ([]byte, error) {
	return r.Stream.(*live.SwitchingSource).PresenceBitmap(ctx)
}

func (r *checkpointHeldRead) RunAt(off, limit uint64) (sparse.Run, error) {
	r.queries.Add(1)
	return r.Stream.RunAt(off, limit)
}

func (r *checkpointHeldRead) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if r.armed.CompareAndSwap(true, false) {
		close(r.entered)
		select {
		case <-r.release:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return r.Stream.ReadAt(ctx, b, off)
}
func (r *checkpointHeldRead) Completed() {
	if source, ok := r.Stream.(interface{ Completed() }); ok {
		source.Completed()
	}
}

func TestExportDiskReadsHolderBeforeReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := newDiffCheckpointFixture(t)
	gid, err := resource.NewClientID()
	requireDiskIO(t, err)
	producer, err := resource.IdentifyProcess(os.Getpid())
	requireDiskIO(t, err)
	cp := *f.cp
	cp.Version, cp.Holder, cp.Generation, cp.CheckpointID = 3, gid, sandboxfile.NewFrozenGeneration(), "pending"
	src, err := sandboxfile.BuildCheckpointSource(ctx, f.cfg, &cp)
	requireDiskIO(t, err)
	sink := snapshot.NewFileSink(f.dir, "pending", nil, false, nil)
	defer sink.Close()
	ref, path, err := sink.AbsorbSandbox(ctx, src)
	requireDiskIO(t, err)
	requireDiskIO(t, sink.CommitSandbox(ctx, ref, path))
	g := checkpoint.Manifest{
		Version: 1, ID: gid, CheckpointID: cp.CheckpointID, Generation: cp.Generation,
		SandboxRef: ref, DirectoryIdentity: f.owner.Identity, Producer: producer,
		Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: "sid"}},
	}
	for i, name := range []string{"root", "data-a", "data-b"} {
		info := f.stores[i].Info()
		g.Disks = append(g.Disks, checkpoint.Disk{
			ID: checkpoint.DiskID(gid, info.DiffID), Name: name, Role: "overlay",
			Info: info, Generation: 1, Data: checkpoint.FileIdentity{Inode: 1},
		})
	}
	requireDiskIO(t, checkpoint.Commit(f.dir, g))
	requireDiskIO(t, g.EnsureMembers(f.dir))
	store, err := holder.NewStore(f.dir)
	requireDiskIO(t, err)
	st, err := NewProcessStorage(plaintextRefConfig())
	requireDiskIO(t, err)
	defer st.Close()

	// Serve only data-a. Never start replay, so the pending version cannot
	// become available locally and opening any other member cannot succeed.
	d := g.Disks[1]
	r, err := store.Read(d.ID)
	requireDiskIO(t, err)
	task := holder.Task{
		Record: r, Local: st.checkpointDiskLocal(f.dir, g, d),
		Prepare: func(ctx context.Context) (fetch.Stream, holder.Metadata, error) {
			v, err := f.stores[1].Export(ctx, f.cp.CheckpointID)
			return v, *r.Metadata, err
		},
		Save: func(context.Context, sparse.Source, holder.Record) (holder.Completion, fetch.Stream, error) {
			return holder.Completion{}, nil, errors.New("unexpected replay")
		},
		Cleanup: func(holder.Record) error { return nil },
	}
	rt, err := holder.NewRuntime(store, gid, []holder.Task{task}, false)
	requireDiskIO(t, err)
	defer rt.AbortStartup()
	requireDiskIO(t, rt.PrepareSources(ctx))
	requireDiskIO(t, rt.PrepareListener())
	requireDiskIO(t, rt.PublishProvider())
	target := t.TempDir()
	out, err := st.publishTestDisk(ctx, diskPublishInput{SourceRef: path, DiskName: d.Name,
		Target: PublicationTarget{Kind: PublicationDirectory, Directory: target}})
	requireDiskIO(t, err)
	if got := readExportedDisk(t, st, out, target, nil); !bytes.Equal(got[:4096], bytes.Repeat([]byte{2}, 4096)) {
		t.Fatal("export did not preserve the selected frozen disk")
	}
}
