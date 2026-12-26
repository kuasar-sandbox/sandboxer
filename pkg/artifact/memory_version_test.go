package artifact

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
	"golang.org/x/sys/unix"
)

type versionFixture struct {
	executor              string
	sentryBuild           string
	publicationSandboxRef string
	descriptorSize        uint64
	pauseSave             func(*testing.T, holder.Task)
	storage               *ProcessStorage
	directory             string
	records               *holder.Store
	skipCompletion        bool
	captureIdentity       memorycheckpoint.CaptureIdentity
}

func newVersionFixture(t *testing.T) *versionFixture {
	t.Helper()
	s, err := NewProcessStorageWithLocalAccess(nil, nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	dir := t.TempDir()
	records, err := holder.NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	return &versionFixture{storage: s, directory: dir, records: records}
}

func (f *versionFixture) capture(t *testing.T, id, parent string, data string, materialized, dirty, released byte) (string, holder.Record) {
	t.Helper()
	size := uint64(4 * 4096)
	if f.executor == snapshot.ExecutorGVisor {
		// Sentry MemoryFiles use a 1 GiB domain. Only the first four pages
		// have data, leaving the rest of the sealed memfd sparse.
		size = 1 << 30
	}
	bitmap := func(bits byte) []byte {
		b := make([]byte, (size/4096+7)/8)
		b[0] = bits
		return b
	}
	return f.captureMap(t, id, parent, data, &memory.CaptureView{Size: size, Materialized: bitmap(materialized), Dirty: bitmap(dirty), Released: bitmap(released)})
}
func (f *versionFixture) captureMap(t *testing.T, id, parent, data string, bits *memory.CaptureView) (string, holder.Record) {
	t.Helper()
	ctx := context.Background()
	owner, err := resource.NewClientID()
	if err != nil {
		t.Fatal(err)
	}
	mem, err := memory.Create("version-test", int64(bits.Size))
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	page := make([]byte, 4096)
	for i := range data {
		for j := range page {
			page[j] = data[i]
		}
		copy(mem.Bytes()[i*4096:], page)
	}
	fd, err := memorycheckpoint.ReadOnlyMemfd(mem.FD())
	if err != nil {
		t.Fatal(err)
	}
	if f.pauseSave != nil {
		t.Cleanup(func() { fd.Close() })
	} else {
		defer fd.Close()
	}
	encoded, err := memorycheckpoint.EncodeMap(bits)
	if err != nil {
		t.Fatal(err)
	}
	sink := snapshot.NewFileSink(f.directory, owner, nil, false, nil)
	defer sink.Close()
	mref, _, err := sink.AbsorbImageSource(ctx, sparse.Dense(bytes.NewReader(encoded), uint64(len(encoded))))
	if err != nil {
		t.Fatal(err)
	}
	d := memorycheckpoint.Descriptor{Version: 1, MemoryID: "memory-" + id, CheckpointID: id, Size: bits.Size, MapRef: mref}
	if parent != "" {
		d.Parents = []string{parent}
	}
	e := "manifest://" + strings.Repeat("a", 64)
	if f.publicationSandboxRef != "" {
		e = f.publicationSandboxRef
	}
	cfg, err := snapshot.MarshalConfig(&snapshot.Config{Version: 1, Executor: f.executor, SandboxRef: e})
	if err != nil {
		t.Fatal(err)
	}
	descriptor := memorycheckpoint.Descriptor{Version: 2, MemoryID: d.MemoryID}
	configJSON := []byte("{}")
	if f.executor == snapshot.ExecutorGVisor {
		build := f.sentryBuild
		if build == "" {
			build = "test"
		}
		configJSON = []byte(fmt.Sprintf(`{"abi":"kuasar-sentry-v1","arch":"amd64","memory_file_bytes":%d,"build":%q,"control_id":"1234567890abcdef1234567890abcdef","cpus":2,"capacity_bytes":536870912,"budget":268435456}`, bits.Size, build))
	}
	source, err := snapshotfile.BuildLocalSource(configJSON, []byte("{}"), cfg, descriptor)
	if err != nil {
		t.Fatal(err)
	}
	if f.descriptorSize != 0 {
		if source.Size() > f.descriptorSize {
			t.Fatal("descriptor exceeds requested size")
		}
		state := append([]byte("{}"), bytes.Repeat([]byte(" "), int(f.descriptorSize-source.Size()))...)
		source, err = snapshotfile.BuildLocalSource(configJSON, state, cfg, descriptor)
		if err != nil || source.Size() != f.descriptorSize {
			t.Fatalf("padding local snapshot: %v", err)
		}
	}
	ref, _, err := sink.AbsorbSnapshot(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	boundRef := ref
	if f.executor == snapshot.ExecutorGVisor {
		boundRef += "@runtime:runtime.bundle:digest:" + strings.Repeat("b", 64)
	}
	if err = memorycheckpoint.CommitVersionedManagedObject(f.directory, owner, d, fd, boundRef, e, "", "", nil, f.captureIdentity); err != nil {
		t.Fatal(err)
	}
	task, err := f.storage.HolderMemoryTask(f.directory, owner, d.MemoryID, "local", fd)
	if err != nil {
		t.Fatal(err)
	}
	if f.pauseSave != nil {
		f.pauseSave(t, task)
		r, err := f.records.Read(d.MemoryID)
		requireDiskIO(t, err)
		return ref, r
	}
	top, _, err := task.Prepare(ctx)
	if err != nil {
		t.Fatal(err)
	}
	done, local, err := task.Save(ctx, top, task.Record)
	if err != nil {
		t.Fatal(err)
	}
	if local != nil {
		local.Close()
	}
	if !f.skipCompletion {
		if err = f.records.Commit(d.MemoryID, owner, done); err != nil {
			t.Fatal(err)
		}
	}
	if err = top.Close(); err != nil {
		t.Fatal(err)
	}
	record, err := f.records.Read(d.MemoryID)
	if err != nil {
		t.Fatal(err)
	}
	return ref, record
}

func (f *versionFixture) open(t *testing.T, ref string) *snapshotfile.Root {
	t.Helper()
	r, err := manifest.ParseRef(ref)
	if err != nil {
		t.Fatal(err)
	}
	p, err := manifest.RefLocations(nil).ResolveFile(r, f.directory)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := f.storage.OpenFile(context.Background(), p, r)
	if err != nil {
		t.Fatal(err)
	}
	root, err := f.storage.OpenSnapshot(context.Background(), stream, SnapshotOpenOptions{LocalDirectory: f.directory})
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func newMemoryCopyStore(t *testing.T, size uint64) *diffstore.Store {
	t.Helper()
	store, err := diffstore.Create(filepath.Join(t.TempDir(), "memory.diff"), diffstore.Options{
		DiffID: "memory", BaseID: "base", LogicalSize: int64(size),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	return store
}

func TestCopyMemoryPagesBatchesAcrossHoles(t *testing.T) {
	// Leave one slot in the first batch, then split a three-page run over
	// the batch boundary. Distinct bytes expose reuse of a pending page.
	const lastRun = 2 * (diffstore.MaxBatchPages - 1)
	const blocks = lastRun + 3
	values := make([]byte, blocks)
	bits := make([]byte, (blocks+7)/8)
	for i := range values {
		if i < lastRun && i%2 != 0 {
			continue
		}
		values[i] = byte(i + 1)
		bits[i/8] |= 1 << (i % 8)
	}
	want := checkpointPageBytes(string(values))
	view := &memory.CaptureView{
		Size: uint64(len(want)), Materialized: bits, Dirty: bits, Released: make([]byte, len(bits)),
	}
	source, _, err := snapshot.CaptureMemory(bytes.NewReader(want), view, false)
	if err != nil {
		t.Fatal(err)
	}
	store := newMemoryCopyStore(t, view.Size)
	before := store.Stats()
	if err := copyMemoryPages(t.Context(), store, source); err != nil {
		t.Fatal(err)
	}
	after := store.Stats()
	if got := after.Commits - before.Commits; got != 2 {
		t.Fatalf("sparse page commits = %d, want one full batch and one tail", got)
	}
	if got := after.DataWritten - before.DataWritten; got != (diffstore.MaxBatchPages+2)*diffstore.PageSize {
		t.Fatalf("unexpected data bytes written: %d", got)
	}
	got := make([]byte, len(want))
	if _, err := store.ReadAt(got, 0); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("sparse copy mismatch: %v", err)
	}
}

func TestCopyMemoryPagesStopsOnReadError(t *testing.T) {
	// The second Data page is missing. A failed copy must not flush its tail.
	view := &memory.CaptureView{
		Size: 3 * diffstore.PageSize, Materialized: []byte{0b101}, Dirty: []byte{0b101}, Released: []byte{0},
	}
	source, _, err := snapshot.CaptureMemory(bytes.NewReader(checkpointPageBytes("a")), view, false)
	if err != nil {
		t.Fatal(err)
	}
	store := newMemoryCopyStore(t, view.Size)
	if err := copyMemoryPages(t.Context(), store, source); !errors.Is(err, io.EOF) {
		t.Fatalf("copy error = %v, want EOF", err)
	}
	if got := store.Stats().DataWritten; got != 0 {
		t.Fatalf("wrote %d bytes from an incomplete batch", got)
	}
}

func TestMemoryVersionExecutor(t *testing.T) {
	for _, tc := range []struct {
		name, parent, child string
	}{
		{"gvisor", snapshot.ExecutorGVisor, snapshot.ExecutorGVisor},
		{"legacy-to-kvm", "", snapshot.ExecutorKVM},
		{"kvm-to-legacy", snapshot.ExecutorKVM, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newVersionFixture(t)
			f.executor = tc.parent
			c1, r1 := f.capture(t, "C1", "", "abcd", 0b1111, 0b1111, 0)
			f.executor = tc.child
			c2, r2 := f.capture(t, "C2", c1, "wxyz", 0b1001, 0b1001, 0b0100)
			v1, err := memorycheckpoint.ReadVersion(r1)
			if err != nil || v1 == nil {
				t.Fatalf("parent version: %+v, %v", v1, err)
			}
			v2, err := memorycheckpoint.ReadVersion(r2)
			if err != nil || v2 == nil || v1.DiffID != v2.DiffID || v2.Generation <= v1.Generation {
				t.Fatalf("versions not continued: %+v, %+v, %v", v1, v2, err)
			}
			root := f.open(t, c2)
			defer root.Close()
			got := make([]byte, 4*diffstore.PageSize)
			if _, err := root.Memory.ReadAt(t.Context(), got, 0); err != nil || !bytes.Equal(got, checkpointPageBytes("wb\x00z")) {
				t.Fatalf("incorrect cumulative pages: %v", err)
			}
		})
	}
}

func TestMemoryVersionExecutorRejectsMixedHistory(t *testing.T) {
	for _, tc := range []struct{ name, parent, child, childBuild, want string }{
		{"legacy-to-gvisor", "", snapshot.ExecutorGVisor, "", "executor mismatch"},
		{"gvisor-to-kvm", snapshot.ExecutorGVisor, snapshot.ExecutorKVM, "", "executor mismatch"},
		{"foreign-build", snapshot.ExecutorGVisor, snapshot.ExecutorGVisor, "other", "identity mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newVersionFixture(t)
			f.executor = tc.parent
			c1, _ := f.capture(t, "C1", "", "abcd", 0b1111, 0b1111, 0)
			f.executor = tc.child
			f.sentryBuild = tc.childBuild
			f.pauseSave = func(t *testing.T, task holder.Task) {
				top, _, err := task.Prepare(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer top.Close()
				_, local, err := task.Save(t.Context(), top, task.Record)
				if local != nil {
					local.Close()
				}
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("mixed history save: %v", err)
				}
			}
			_, r := f.capture(t, "C2", c1, "wxyz", 1, 1, 0)
			if r.Complete || len(r.Versions) != 0 {
				t.Fatal("mixed history advanced the version")
			}
		})
	}
}

func TestMemoryVersionExecutorRequiresBoundSnapshot(t *testing.T) {
	f := newVersionFixture(t)
	ref, record := f.capture(t, "C1", "", "abcd", 0b1111, 0b1111, 0)
	object, _, err := memorycheckpoint.ReadObject(f.directory, record.ID)
	if err != nil {
		t.Fatal(err)
	}
	open := func(ctx context.Context, raw string) (fetch.Stream, error) {
		if raw != ref {
			t.Fatal("unexpected snapshot reference")
		}
		r, err := manifest.ParseRef(raw)
		if err != nil {
			return nil, err
		}
		path, err := manifest.RefLocations(nil).ResolveFile(r, f.directory)
		if err != nil {
			return nil, err
		}
		return f.storage.OpenFile(ctx, path, r)
	}
	other := "manifest://" + strings.Repeat("b", 64)
	for name, corrupt := range map[string]func(*memorycheckpoint.FrozenObject){
		"memory":   func(o *memorycheckpoint.FrozenObject) { o.Descriptor.MemoryID = "other" },
		"sandbox":  func(o *memorycheckpoint.FrozenObject) { o.SandboxRef = other },
		"baseline": func(o *memorycheckpoint.FrozenObject) { o.Baseline = []string{other} },
	} {
		t.Run(name, func(t *testing.T) {
			wrong := object
			corrupt(&wrong)
			if _, err := versionFrame(t.Context(), wrong, nil, open); !errors.Is(err, holder.ErrConflict) {
				t.Fatalf("wrong binding: %v", err)
			}
		})
	}
}

func TestMemoryVersionDataAroundZeroKeepsPredecessor(t *testing.T) {
	f := newVersionFixture(t)
	c1, _ := f.capture(t, "C1", "", "abcd", 0b1111, 0b1111, 0)
	c2, _ := f.capture(t, "C2", c1, "wxyz", 0b1001, 0b1001, 0b0100)
	check := func(ref, want string) {
		t.Helper()
		root := f.open(t, ref)
		defer root.Close()
		got := make([]byte, 4*diffstore.PageSize)
		if _, err := root.Memory.ReadAt(t.Context(), got, 0); err != nil || !bytes.Equal(got, checkpointPageBytes(want)) {
			t.Fatalf("want pages %q: %v", want, err)
		}
	}
	check(c2, "wb\x00z")
	check(c1, "abcd")
}

func TestMemoryVersionCumulativeHolesAndZeroSurviveParentDeletion(t *testing.T) {
	f := newVersionFixture(t)
	c1, r1 := f.capture(t, "C1", "", "abcd", 1, 1, 2)
	c2, r2 := f.capture(t, "C2", c1, "zzzz", 0, 4, 0)
	v1, err := memorycheckpoint.ReadVersion(r1)
	if err != nil {
		t.Fatal(err)
	}
	v2, err := memorycheckpoint.ReadVersion(r2)
	if err != nil {
		t.Fatal(err)
	}
	if v1.DiffID != v2.DiffID || v2.Generation <= v1.Generation {
		t.Fatalf("not continued: %+v %+v", v1, v2)
	}
	if err = f.records.MarkDeleting(r1.ID, false); err != nil {
		t.Fatal(err)
	}
	if err = f.records.ExecuteDeletion(context.Background(), r1.ID); err != nil {
		t.Fatal(err)
	}
	root := f.open(t, c2)
	defer root.Close()
	if root.LocalCheckpoint.History != nil || root.LocalCheckpoint.HistoryFull != nil {
		t.Fatal("completed version retained absorbed history")
	}
	for i, kind := range []sparse.RunKind{sparse.Data, sparse.Zero, sparse.Hole, sparse.Hole} {
		run, err := root.Memory.RunAt(uint64(i*4096), 4096)
		if err != nil || run.Kind() != kind {
			t.Fatalf("page %d: %v %v", i, run, err)
		}
	}
	p := make([]byte, 4096)
	if _, err = root.Memory.ReadAt(context.Background(), p, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(p, bytes.Repeat([]byte{'a'}, 4096)) {
		t.Fatal("all-Hole successor lost inherited bytes")
	}
	if _, err = os.Stat(filepath.Join(f.directory, v2.Output().Path)); err != nil {
		t.Fatal("parent deletion removed shared DIFF:", err)
	}
}

func TestMemoryVersionBranchKeepsOriginalFixedContents(t *testing.T) {
	f := newVersionFixture(t)
	c1, r1 := f.capture(t, "C1", "", "abcd", 1, 1, 2)
	c2, r2 := f.capture(t, "C2", c1, "xyzw", 1, 1, 0)
	branch, rb := f.capture(t, "branch", c1, "pqrs", 4, 4, 0)
	v1, _ := memorycheckpoint.ReadVersion(r1)
	v2, _ := memorycheckpoint.ReadVersion(r2)
	vb, _ := memorycheckpoint.ReadVersion(rb)
	if v1.DiffID != v2.DiffID || vb.DiffID == v2.DiffID {
		t.Fatalf("incorrect branching: %v %v %v", v1, v2, vb)
	}
	for _, test := range []struct {
		ref   string
		page  int
		value byte
	}{{c1, 0, 'a'}, {c2, 0, 'x'}, {branch, 0, 'a'}, {branch, 2, 'r'}} {
		t.Run(fmt.Sprintf("%c/%d", test.value, test.page), func(t *testing.T) {
			root := f.open(t, test.ref)
			defer root.Close()
			p := make([]byte, 4096)
			if _, err := root.Memory.ReadAt(context.Background(), p, uint64(test.page*4096)); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(p, bytes.Repeat([]byte{test.value}, 4096)) {
				t.Fatalf("wrong fixed value: %x", p[:8])
			}
		})
	}
}

func TestMemoryVersionRepeatedOverwriteReclaimsSharedBlocks(t *testing.T) {
	f := newVersionFixture(t)
	size := uint64(8 << 20)
	if os.Getenv("CHECKPOINT_MEMORY_STRESS") == "1" {
		size = 8 << 30
	}
	const changed = 8 << 20
	materialized := make([]byte, size/(4096*8))
	for i := uint64(0); i < changed/(4096*8); i++ {
		materialized[i] = 255
	}
	bits := &memory.CaptureView{Size: size, Materialized: materialized, Dirty: materialized, Released: make([]byte, len(materialized))}
	var previous holder.Record
	var parent string
	var firstAllocation int64
	var sharedPath string
	var pinned *diffstore.View
	for generation := 0; generation < 10; generation++ {
		ref, record := f.captureMap(t, fmt.Sprintf("round-%d", generation), parent, strings.Repeat(string(rune('a'+generation)), changed/4096), bits)
		version, err := memorycheckpoint.ReadVersion(record)
		if err != nil {
			t.Fatal(err)
		}
		nextPath := filepath.Join(f.directory, version.Output().Path)
		if sharedPath != "" && sharedPath != nextPath {
			t.Fatal("linear history split shared root")
		}
		sharedPath = nextPath
		if generation == 0 {
			pinned, err = f.storage.openMemoryVersion(context.Background(), f.directory, record)
			if err != nil {
				t.Fatal(err)
			}
			defer pinned.Close()
		}
		if previous.ID != "" {
			if err = f.records.MarkDeleting(previous.ID, false); err != nil {
				t.Fatal(err)
			}
			if err = f.records.ExecuteDeletion(context.Background(), previous.ID); err != nil {
				t.Fatal(err)
			}
		}
		if generation == 2 {
			if err = pinned.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if err = cleanupMemoryVersions(context.Background(), f.directory); err != nil {
			t.Fatal(err)
		}
		var stat unix.Stat_t
		if err = unix.Stat(sharedPath, &stat); err != nil {
			t.Fatal(err)
		}
		allocation := stat.Blocks * 512
		t.Logf("capacity=%d generation=%d allocated=%d", size, generation+1, allocation)
		if generation == 2 {
			firstAllocation = allocation
		}
		if generation > 2 && allocation > firstAllocation+changed {
			t.Fatalf("allocation grew with overwritten generations: %d -> %d", firstAllocation, allocation)
		}
		opened := f.open(t, ref)
		p := make([]byte, 1)
		if _, err = opened.Memory.ReadAt(context.Background(), p, 0); err != nil || p[0] != byte('a'+generation) {
			t.Fatal("latest generation mismatch", err)
		}
		opened.Close()
		previous, parent = record, ref
	}
	if err := f.records.MarkDeleting(previous.ID, false); err != nil {
		t.Fatal(err)
	}
	if err := f.records.ExecuteDeletion(context.Background(), previous.ID); err != nil {
		t.Fatal(err)
	}
	if err := cleanupMemoryVersions(context.Background(), f.directory); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(sharedPath); !os.IsNotExist(err) {
		t.Fatalf("unreferenced final root was not retired: %v", err)
	}
}

func TestMemoryVersionPolicyChangeCreatesEncryptedCumulativeOutput(t *testing.T) {
	f := newVersionFixture(t)
	c1, r1 := f.capture(t, "plain", "", "abcd", 3, 3, 4)
	v1, err := memorycheckpoint.ReadVersion(r1)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("MANIFEST_KEY", strings.Repeat("31", 32))
	encrypted, err := NewProcessStorage(&config.ManifestConfig{Crypto: manifestcrypto.Config{Local: manifestcrypto.LocalAuto}})
	if err != nil {
		t.Fatal(err)
	}
	defer encrypted.Close()
	f.storage = encrypted
	c2, r2 := f.capture(t, "encrypted", c1, "xyzw", 2, 2, 0)
	v2, err := memorycheckpoint.ReadVersion(r2)
	if err != nil {
		t.Fatal(err)
	}
	if v2.DiffID == v1.DiffID {
		t.Fatal("auto encryption reused plaintext output")
	}
	info, err := diffstore.Probe(filepath.Join(f.directory, v2.Output().Path))
	if err != nil || !info.Encrypted {
		t.Fatalf("new output is not encrypted: %+v %v", info, err)
	}
	root := f.open(t, c2)
	defer root.Close()
	for i, want := range []byte{'a', 'y', 0, 0} {
		p := make([]byte, 4096)
		if _, err := root.Memory.ReadAt(context.Background(), p, uint64(i*4096)); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(p, bytes.Repeat([]byte{want}, 4096)) {
			t.Fatalf("page %d lost inherited/changed/zero bytes", i)
		}
	}
	for i, kind := range []sparse.RunKind{sparse.Data, sparse.Data, sparse.Zero, sparse.Hole} {
		run, err := root.Memory.RunAt(uint64(i*4096), 4096)
		if err != nil || run.Kind() != kind {
			t.Fatalf("page %d layout: %v %v", i, run, err)
		}
	}
}

func TestRunningMaintenanceReclaimsMemoryAfterLastReaderCloses(t *testing.T) {
	f := newVersionFixture(t)
	const pages = 512
	bits := func() *memory.CaptureView {
		return &memory.CaptureView{Size: pages * 4096, Materialized: bytes.Repeat([]byte{255}, pages/8), Dirty: bytes.Repeat([]byte{255}, pages/8), Released: make([]byte, pages/8)}
	}
	c1, r1 := f.captureMap(t, "old", "", strings.Repeat("a", pages), bits())
	v1, err := memorycheckpoint.ReadVersion(r1)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := v1.Open(context.Background(), f.directory, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	_, r2 := f.captureMap(t, "current", c1, strings.Repeat("b", pages), bits())
	v2, err := memorycheckpoint.ReadVersion(r2)
	if err != nil {
		t.Fatal(err)
	}
	if v1.DiffID != v2.DiffID {
		t.Fatal("fixture did not share DIFF")
	}
	p := filepath.Join(f.directory, v2.Output().Path)
	allocated := func() int64 {
		var st unix.Stat_t
		if err := unix.Stat(p, &st); err != nil {
			t.Fatal(err)
		}
		return st.Blocks * 512
	}
	before := allocated()
	// A later saver owns the same DIFF while C1 has no durable reference.
	memoryOwner, err := diffstore.LockExistingDirectory(filepath.Join(f.directory, "memory"))
	if err != nil {
		t.Fatal(err)
	}
	defer memoryOwner.Close()
	writer, err := diffstore.Open(p, diffstore.Options{DiffID: v2.DiffID})
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	process, err := resource.IdentifyProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	pending := holder.Record{Version: holder.Version, ID: "pending-saver", Owner: r2.Owner, Origin: holder.Origin{Kind: "memfd", Ref: "pending-saver"}, Metadata: r2.Metadata, Versions: []holder.VersionOutput{{Path: v2.Output().Path, DiffID: v2.DiffID, CheckpointID: "next"}}}
	if err = f.records.Create(pending); err != nil {
		t.Fatal(err)
	}
	claim, err := f.records.Claim([]holder.Record{pending}, false)
	if err != nil {
		t.Fatal(err)
	}
	defer claim.Close()
	if err = f.records.Update(pending.ID, pending.Owner, func(r *holder.Record) error {
		r.Provider = &holder.Provider{Ref: "@kuasar.holder." + pending.Owner, Peer: &process}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = f.records.MarkDeleting(r1.ID, false); err != nil {
		t.Fatal(err)
	}
	if err = f.records.ExecuteDeletion(context.Background(), r1.ID); !errors.Is(err, holder.ErrVersionBusy) {
		t.Fatalf("live saver did not defer physical deletion: %v", err)
	}
	plans := []holderDeletion{{store: f.records, id: r1.ID}}
	if err := executeHolderDeletion(context.Background(), plans); !errors.Is(err, ErrCheckpointMemoryReadersBusy) {
		t.Fatalf("verified saver did not defer cleanup: %v", err)
	}
	plans = append(plans, holderDeletion{store: f.records, id: "missing-record"})
	if err := executeHolderDeletion(context.Background(), plans); !errors.Is(err, os.ErrNotExist) || errors.Is(err, ErrCheckpointMemoryReadersBusy) {
		t.Fatalf("deferred saver hid another cleanup error: %v", err)
	}
	owner, err := diffstore.LockDirectory(f.directory)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	if err = os.MkdirAll(filepath.Join(f.directory, "diffs"), 0700); err != nil {
		t.Fatal(err)
	}
	maintenance, err := diffstore.NewDirectoryMaintenance(owner, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer maintenance.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	failures := make(chan string, 8)
	if err = maintenance.Start(ctx, func(r diffstore.DirectoryGCResult) {
		if r.Error != "" {
			select {
			case failures <- r.Error:
			default:
			}
		}
	}, func(ctx context.Context) error { return MaintainMemoryVersions(ctx, f.directory) }); err != nil {
		t.Fatal(err)
	}
	if err = writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err = claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err = memoryOwner.Close(); err != nil {
		t.Fatal(err)
	}
	// No new cleanup operation is issued after the saver releases ownership.
	deadline := time.Now().Add(8 * time.Second)
	for {
		record, err := f.records.Read(r1.ID)
		if err != nil {
			t.Fatal(err)
		}
		if record.Deleted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("online deletion did not resume after saver exit")
		}
		time.Sleep(20 * time.Millisecond)
	}
	page := make([]byte, 4096)
	if _, err = reader.ReadAt(ctx, page, 0); err != nil || page[0] != 'a' {
		t.Fatalf("fixed reader lost content: %v", err)
	}
	if err = reader.Close(); err != nil {
		t.Fatal(err)
	}
	// Only observe allocation; no listing, cleanup, capture or GC drives progress.
	deadline = time.Now().Add(8 * time.Second)
	for allocated() > before-pages*4096/2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if after := allocated(); after > before-pages*4096/2 {
		t.Fatalf("online GC stalled after reader exit: before=%d after=%d", before, after)
	}
	select {
	case failure := <-failures:
		t.Fatal(failure)
	default:
	}
}
