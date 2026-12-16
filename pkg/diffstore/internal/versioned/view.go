package versioned

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore/internal/presence"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore/internal/sectorcrypt"
	"golang.org/x/crypto/xts"
	"golang.org/x/sys/unix"
)

// View is a sequential sparse export with independent file descriptions and a
// fixed-version pin. It creates no activity bitmap, plaintext cache or writer.
// Empty-ID views require the caller to keep the active DIFF quiescent.
type View struct {
	external   FrozenSource
	capture    string
	mu         sync.Mutex
	file, lock *os.File
	info       Info
	cipher     *xts.Cipher
	presence   []byte
	root       uint64
	generation uint64 // The already persisted checkpoint epoch; zero for an active view.
	next       uint64
	cache      *pageCache
	overlay    map[uint64][]byte
	closed     bool
}

func (v *View) Info() Info   { return v.info }
func (v *View) Size() uint64 { return uint64(v.info.LogicalSize) }

// PresenceBitmap returns private logical coverage for this pinned version.
// An external source without bitmap support returns nil, nil so an older
// provider can still be opened using its verified sparse runs.
func (v *View) PresenceBitmap(ctx context.Context) ([]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil, os.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if v.external != nil {
		if src, ok := v.external.(interface {
			PresenceBitmap(context.Context) ([]byte, error)
		}); ok {
			return src.PresenceBitmap(ctx)
		}
		return nil, nil
	}
	// Keep the root check on open. Descendant boundaries are validated by
	// payloadRange when the corresponding interval is requested.
	if v.root != 0 {
		if _, err := inspectNode(v, v.root); err != nil {
			return nil, err
		}
	}
	return append([]byte(nil), v.presence...), nil
}

// FrozenGeneration identifies the selected fixed version without reading data.
// An active view has no frozen identity.
func (v *View) FrozenGeneration() uint64 { return v.generation }
func (v *View) read(page uint64) ([]byte, error) {
	if b, ok := v.overlay[page]; ok {
		return b, nil
	}
	if b, ok := v.cache.get(page); ok {
		return b, nil
	}
	b, err := readFull(v.file, page)
	if err != nil {
		return nil, err
	}
	v.cache.put(page, b)
	return b, nil
}
func (v *View) Close() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil
	}
	v.closed = true
	if v.external != nil {
		return v.external.Close()
	}
	err := errors.Join(v.file.Close(), v.lock.Close())
	v.cache = nil
	v.overlay = nil
	v.presence = nil
	v.cipher = nil
	return err
}

func OpenExport(ctx context.Context, path, id string, key *[32]byte) (*View, error) {
	f, err := openData(path, unix.O_RDONLY)
	if err != nil {
		return nil, err
	}
	b, err := readFull(f, 0)
	if err != nil {
		f.Close()
		return nil, err
	}
	info, xc, err := parseHeader(b, key, false)
	if err != nil {
		f.Close()
		return nil, err
	}
	return openView(ctx, f, path+".lock", id, info, xc)
}
func (s *Store) Export(ctx context.Context, id string) (*View, error) {
	if err := WaitInitialized(s, ctx); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.healthy(ctx); err != nil {
		return nil, err
	}
	if s.metadataOnly && s.info.Encrypted {
		return nil, ErrEncryptionRequired
	}
	// Opening procfs gives an independent open file description for the same
	// inode, including after atomic publication renamed the temporary data file.
	path := fmt.Sprintf("/proc/self/fd/%d", s.file.Fd())
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_DIRECT, 0)
	if err != nil {
		return nil, err
	}
	return openView(ctx, os.NewFile(uintptr(fd), path), s.lockPath, id, s.info, s.cipher)
}
func openView(ctx context.Context, f *os.File, lockPath, id string, info Info, xc *xts.Cipher) (*View, error) {
	lock, err := openLock(lockPath)
	if err != nil {
		f.Close()
		return nil, err
	}
	fail := func(err error) (*View, error) { f.Close(); lock.Close(); return nil, err }
	if err = ctx.Err(); err != nil {
		return fail(err)
	}
	if err = ofd(lock, unix.F_RDLCK, metadataByte, true); err != nil {
		return fail(err)
	}
	v := &View{file: f, lock: lock, info: info, cipher: xc, cache: newCache(cachePages), overlay: make(map[uint64][]byte)}
	records, err := readRedo(f, nil, info.LogicalSize)
	if err != nil {
		return fail(err)
	}
	for _, r := range records {
		v.overlay[r.page] = r.data
	}
	b, err := v.read(1)
	if err != nil {
		return fail(err)
	}
	var ctrl control
	if err = decodeJSON(b, "KDCONT4", &ctrl); err != nil {
		return fail(err)
	}
	if ctrl.Retired {
		return fail(ErrRetired)
	}
	v.root, v.next = ctrl.Root, ctrl.Next
	if id != "" {
		if err = ValidID(id); err != nil {
			return fail(err)
		}
		found := false
		for slot, count := ctrl.Head, uint64(0); slot != 0; count++ {
			if count >= ctrl.Next || slot >= ctrl.Next {
				return fail(fmt.Errorf("diffstore: checkpoint chain cycle"))
			}
			b, err = v.read(slotPage(slot))
			if err != nil {
				return fail(err)
			}
			var cp checkpoint
			if err = decodeJSON(b, "KDCP4", &cp); err != nil {
				return fail(err)
			}
			if cp.ID == id {
				if !cp.Visible || !cp.Retained {
					return fail(ErrNotExist)
				}
				if err = ofd(lock, unix.F_RDLCK, checkpointLockBase+int64(slot), false); err != nil {
					return fail(err)
				}
				v.root = cp.Root
				v.generation = cp.Epoch
				v.presence, err = readSnapshotPresence(v.read, cp, info.LogicalSize, ctrl.Next)
				if err != nil {
					return fail(err)
				}
				found = true
				break
			}
			slot = cp.Next
		}
		if !found {
			return fail(ErrNotExist)
		}
	}
	if id == "" {
		v.presence, err = loadPresence(v.read, info.LogicalSize)
		if err != nil {
			return fail(err)
		}
	}
	if err = ofd(lock, unix.F_RDLCK, readerByte, false); err != nil {
		return fail(err)
	}
	if err = ofd(lock, unix.F_UNLCK, metadataByte, false); err != nil {
		return fail(err)
	}
	return v, nil
}

func probeCurrent(path string, f *os.File, info Info) (Info, error) {
	lock, err := openLock(path + ".lock")
	if err != nil {
		return Info{}, err
	}
	defer lock.Close()
	if err = ofd(lock, unix.F_RDLCK, metadataByte, true); err != nil {
		return Info{}, err
	}
	records, err := readRedo(f, nil, info.LogicalSize)
	if err != nil {
		return Info{}, err
	}
	overlay := make(map[uint64][]byte, len(records))
	for _, r := range records {
		overlay[r.page] = r.data
	}
	read := func(page uint64) ([]byte, error) {
		if b, ok := overlay[page]; ok {
			return b, nil
		}
		return readFull(f, page)
	}
	b, err := read(1)
	if err != nil {
		return Info{}, err
	}
	var ctrl control
	if err = decodeJSON(b, "KDCONT4", &ctrl); err != nil {
		return Info{}, err
	}
	if ctrl.Retired {
		return Info{}, ErrRetired
	}
	if ctrl.Current != 0 {
		b, err = read(slotPage(ctrl.Current))
		if err != nil {
			return Info{}, err
		}
		var cp checkpoint
		if err = decodeJSON(b, "KDCP4", &cp); err != nil {
			return Info{}, err
		}
		if cp.Visible {
			info.CurrentCheckpoint = cp.ID
		}
	}
	return info, nil
}

type viewRun struct {
	v        *View
	off, end uint64
	kind     sparse.RunKind
}

func (r viewRun) Offset() uint64       { return r.off }
func (r viewRun) End() uint64          { return r.end }
func (r viewRun) Kind() sparse.RunKind { return r.kind }
func (r viewRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if off > r.end-r.off || uint64(len(b)) > r.end-r.off-off {
		return 0, fmt.Errorf("diffstore: read outside export run")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if r.kind != sparse.Data {
		clear(b)
		return len(b), nil
	}
	return r.v.ReadAt(ctx, b, r.off+off)
}

// RunAtContext propagates cancellation through optional layout providers.
// Older sources expose only a synchronous local run list.
func RunAtContext(ctx context.Context, source sparse.Source, off, limit uint64) (sparse.Run, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s, ok := source.(interface {
		RunAtContext(context.Context, uint64, uint64) (sparse.Run, error)
	}); ok {
		return s.RunAtContext(ctx, off, limit)
	}
	return source.RunAt(off, limit)
}

func (v *View) RunAt(off, limit uint64) (sparse.Run, error) {
	return v.RunAtContext(context.Background(), off, limit)
}

// RunAtContext uses the request lifetime for both local index traversal
// and a pending layout query to an external Holder.
func (v *View) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if off >= v.Size() {
		return nil, io.EOF
	}
	if limit == 0 {
		return nil, fmt.Errorf("diffstore: zero run limit")
	}
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return nil, os.ErrClosed
	}
	if external := v.external; external != nil {
		// The Holder manages in-flight requests. Let Close interrupt a blocked
		// lookup even for callers of RunAt without a cancellation context.
		v.mu.Unlock()
		return RunAtContext(ctx, external, off, limit)
	}
	defer v.mu.Unlock()
	end := v.Size()
	if limit < end-off {
		end = off + limit
	}
	block := off / PageSize
	if presence.Has(v.presence, block) {
		end = min(end, (block+MaxPresencePages)*PageSize)
	}
	end = min(end, presence.End(v.presence, block, (end+PageSize-1)/PageSize)*PageSize)
	if !presence.Has(v.presence, block) {
		return viewRun{v, off, end, sparse.Hole}, nil
	}
	// Use the same bounded traversal and adjacent-subtree validation as the
	// active owner: a corrupt separator must not turn retained Data into Zero.
	var mapped [MaxPresencePages]bool
	pages := (end+PageSize-1)/PageSize - block
	if v.root != 0 {
		if err := payloadRange(ctx, v, v.root, block, block+pages, mapped[:pages], 0, v.Size()/PageSize-1, 0); err != nil {
			return nil, err
		}
	}
	kind := sparse.Zero
	if mapped[0] {
		kind = sparse.Data
	}
	for i := uint64(1); i < pages; i++ {
		if mapped[i] != mapped[0] {
			end = min(end, (block+i)*PageSize)
			break
		}
	}
	return viewRun{v, off, end, kind}, nil
}
func (v *View) ReadAt(ctx context.Context, p []byte, off uint64) (int, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return 0, os.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if v.external != nil {
		return v.external.ReadAt(ctx, p, off)
	}
	if off > v.Size() {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off == v.Size() {
		return 0, io.EOF
	}
	count := len(p)
	if uint64(count) > v.Size()-off {
		count = int(v.Size() - off)
	}
	done := 0
	for done < count {
		if err := ctx.Err(); err != nil {
			return done, err
		}
		pos := off + uint64(done)
		block := pos / PageSize
		inner := int(pos % PageSize)
		if !presence.Has(v.presence, block) {
			n := min(count-done, PageSize-inner)
			clear(p[done : done+n])
			done += n
			continue
		}
		slot, err := lookup(v, v.root, block)
		if err != nil {
			return done, err
		}
		if slot == 0 {
			if v.root != 0 {
				var mapped [1]bool
				if err := payloadRange(ctx, v, v.root, block, block+1, mapped[:], 0, v.Size()/PageSize-1, 0); err != nil {
					return done, err
				}
			}
			n := min(count-done, PageSize-inner)
			clear(p[done : done+n])
			done += n
			continue
		}
		n, err := v.readMapped(ctx, p[done:count], block, slot, inner)
		done += n
		if err != nil {
			return done, err
		}
	}
	if done < len(p) {
		return done, io.EOF
	}
	return done, nil
}

// readMapped groups discontiguous physical runs of a fixed version. Keep the
// index walk under View.mu and overlap only independent data reads. Close
// cannot release the pin until all reads have joined.
func (v *View) readMapped(ctx context.Context, dst []byte, block, slot uint64, inner int) (int, error) {
	type span struct {
		block, page              uint64
		pages, inner, start, end int
		buf                      []byte
		err                      error
	}
	// Bound each batch by the number of shared direct I/O buffers.
	var spans [4]span
	count, planned := 0, 0
	var nextPage uint64
	var lookupErr error
	for planned < len(dst) {
		if planned != 0 {
			if !presence.Has(v.presence, block) {
				break
			}
			next, err := lookup(v, v.root, block)
			if err != nil {
				lookupErr = err
				break
			}
			if next == 0 {
				break
			}
			slot = next
		}
		page := slotPage(slot)
		if count == 0 || page != nextPage || spans[count-1].pages == MaxPresencePages {
			if count == len(spans) {
				break
			}
			spans[count] = span{block: block, page: page, inner: inner, start: planned}
			count++
		}
		nextPage = page + 1
		planned += min(len(dst)-planned, PageSize-inner)
		spans[count-1].pages++
		spans[count-1].end = planned
		block++
		inner = 0
	}
	read := func(s *span) {
		if s.err = ctx.Err(); s.err != nil {
			return
		}
		s.buf, s.err = directRead(v.file, s.pages*PageSize, int64(s.page)*PageSize)
		sectorcrypt.Transform(v.cipher, s.buf, s.block*(PageSize/sectorcrypt.UnitSize), false)
	}
	if count == 1 {
		read(&spans[0])
	} else {
		var wg sync.WaitGroup
		for i := 1; i < count; i++ {
			wg.Go(func() { read(&spans[i]) })
		}
		read(&spans[0])
		wg.Wait()
	}
	// Publish only the completed prefix, even when later spans finished
	// successfully before an earlier short read. Clear every plaintext copy.
	var readErr error
	done := 0
	for _, s := range spans[:count] {
		if readErr == nil {
			if len(s.buf) > s.inner {
				done += copy(dst[s.start:s.end], s.buf[s.inner:])
			}
			readErr = s.err
		}
		clear(s.buf)
	}
	if readErr != nil {
		return done, readErr
	}
	return done, lookupErr
}

type FrozenSource interface {
	sparse.Source
	io.Closer
}

// NewFrozenView wraps a protected immutable Upper whose physical named version
// may still be preparing. The capture identity is fixed before publication and
// survives the source's internal switch to a local version.
func NewFrozenView(source FrozenSource, info Info, capture string, physical uint64) (*View, error) {
	if source == nil || info.LogicalSize <= 0 || source.Size() != uint64(info.LogicalSize) || info.DiffID == "" || info.CurrentCheckpoint == "" || capture == "" {
		return nil, fmt.Errorf("diffstore: invalid frozen source identity")
	}
	return &View{external: source, info: info, capture: capture, generation: physical}, nil
}

func (v *View) FrozenCaptureGeneration() string { return v.capture }
