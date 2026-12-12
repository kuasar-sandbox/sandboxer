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
	return openExport(ctx, path, id, key, false)
}

// InspectExport pins and validates the named version without exposing payload.
// Encrypted payload authentication remains the responsibility of OpenExport.
func InspectExport(ctx context.Context, path, id string) (Info, uint64, error) {
	view, err := openExport(ctx, path, id, nil, true)
	if err != nil {
		return Info{}, 0, err
	}
	info, generation := view.Info(), view.FrozenGeneration()
	return info, generation, view.Close()
}

func openExport(ctx context.Context, path, id string, key *[32]byte, metadata bool) (*View, error) {
	f, err := openData(path, unix.O_RDONLY)
	if err != nil {
		return nil, err
	}
	b, err := readFull(f, 0)
	if err != nil {
		f.Close()
		return nil, err
	}
	info, xc, err := parseHeader(b, key, metadata)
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
func (v *View) RunAt(off, limit uint64) (sparse.Run, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil, os.ErrClosed
	}
	if off >= v.Size() {
		return nil, io.EOF
	}
	if limit == 0 {
		return nil, fmt.Errorf("diffstore: zero run limit")
	}
	if v.external != nil {
		return v.external.RunAt(off, limit)
	}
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
		if err := payloadRange(context.Background(), v, v.root, block, block+pages, mapped[:pages], 0, v.Size()/PageSize-1, 0); err != nil {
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
		blocks := 1
		for blocks < 256 && blocks*PageSize-inner < count-done {
			if !presence.Has(v.presence, block+uint64(blocks)) {
				break
			}
			next, err := lookup(v, v.root, block+uint64(blocks))
			if err != nil {
				return done, err
			}
			if next == 0 || slotPage(next) != slotPage(slot)+uint64(blocks) {
				break
			}
			blocks++
		}
		b, err := directRead(v.file, blocks*PageSize, int64(slotPage(slot))*PageSize)
		if err != nil {
			return done, err
		}
		sectorcrypt.Transform(v.cipher, b, block*(PageSize/sectorcrypt.UnitSize), false)
		n := min(count-done, len(b)-inner)
		copy(p[done:done+n], b[inner:inner+n])
		clear(b)
		done += n
	}
	if done < len(p) {
		return done, io.EOF
	}
	return done, nil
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
