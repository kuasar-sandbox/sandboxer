package diffstore

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sort"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"golang.org/x/sys/unix"
)

const frozenHeader = 32
const frozenEntry = 16

var frozenMagic = [8]byte{'K', 'S', 'F', 'R', 'O', 'Z', 'N', 1}

type frozenPage struct{ block, offset uint64 }

// FrozenPages owns an immutable package of accepted Data and Zero mutations.
// Zero has an index entry only. Holes are absent, and are resolved by Upper
// against the exclusively owned active DIFF, never against a Base.
type FrozenPages struct {
	File  *os.File
	size  uint64
	pages []frozenPage
}

func (p *FrozenPages) Close() error {
	if p.File == nil {
		return nil
	}
	return p.File.Close()
}
func (p *FrozenPages) Size() uint64 { return p.size }
func (p *FrozenPages) Count() int   { return len(p.pages) }

func packFrozenPages(ctx context.Context, cow *Disk) (_ *FrozenPages, retErr error) {
	cow.cache.mu.Lock()
	var pages []*cachePage
	for key, p := range cow.cache.pages {
		if key.cow == cow && p.state == cacheDirty {
			pages = append(pages, p)
		}
	}
	cow.cache.mu.Unlock()
	if len(pages) == 0 {
		return &FrozenPages{size: uint64(cow.size)}, nil
	}
	sort.Slice(pages, func(i, j int) bool { return pages[i].key.block < pages[j].key.block })
	fd, err := unix.MemfdCreate("checkpoint-dirty", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), "checkpoint-dirty")
	defer func() {
		if retErr != nil {
			file.Close()
		}
	}()
	index := make([]byte, frozenHeader+len(pages)*frozenEntry)
	copy(index, frozenMagic[:])
	binary.LittleEndian.PutUint64(index[8:], uint64(cow.size))
	binary.LittleEndian.PutUint64(index[16:], uint64(len(pages)))
	dataOffset := uint64(len(index))
	binary.LittleEndian.PutUint64(index[24:], dataOffset)
	result := &FrozenPages{File: file, size: uint64(cow.size), pages: make([]frozenPage, 0, len(pages))}
	buffer := make([]byte, min(len(pages), MaxBatchPages)*cowBlockSize)
	defer clear(buffer)
	used := 0
	flush := func() error {
		if used == 0 {
			return nil
		}
		n, err := file.WriteAt(buffer[:used], int64(dataOffset)-int64(used))
		if err != nil {
			return err
		}
		if n != used {
			return io.ErrShortWrite
		}
		used = 0
		return nil
	}
	for i, p := range pages {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		at := uint64(math.MaxUint64)
		if !p.zero {
			at = dataOffset
			copy(buffer[used:], p.data[:])
			used += cowBlockSize
			dataOffset += cowBlockSize
			if used == len(buffer) {
				if err := flush(); err != nil {
					return nil, err
				}
			}
		}
		result.pages = append(result.pages, frozenPage{uint64(p.key.block), at})
		binary.LittleEndian.PutUint64(index[frozenHeader+i*frozenEntry:], uint64(p.key.block))
		binary.LittleEndian.PutUint64(index[frozenHeader+i*frozenEntry+8:], at)
	}
	if err := flush(); err != nil {
		return nil, err
	}
	if n, err := file.WriteAt(index, 0); err != nil {
		return nil, err
	} else if n != len(index) {
		return nil, io.ErrShortWrite
	}
	if _, err = unix.FcntlInt(file.Fd(), unix.F_ADD_SEALS, unix.F_SEAL_GROW|unix.F_SEAL_SHRINK|unix.F_SEAL_WRITE|unix.F_SEAL_SEAL); err != nil {
		return nil, err
	}
	return result, nil
}

// OpenFrozenPages validates an explicitly inherited sealed FD. It owns a
// duplicate, so the sender can retain its copy until independent ownership ACK.
func OpenFrozenPages(file *os.File, size uint64) (_ *FrozenPages, retErr error) {
	if size == 0 || size%4096 != 0 {
		return nil, fmt.Errorf("diffstore: invalid frozen package geometry")
	}
	if file == nil {
		return &FrozenPages{size: size}, nil
	}
	seals, err := unix.FcntlInt(file.Fd(), unix.F_GET_SEALS, 0)
	required := unix.F_SEAL_GROW | unix.F_SEAL_SHRINK | unix.F_SEAL_WRITE | unix.F_SEAL_SEAL
	if err != nil || seals&required != required {
		return nil, fmt.Errorf("diffstore: dirty package is not sealed")
	}
	st, err := file.Stat()
	if err != nil {
		return nil, err
	}
	var header [frozenHeader]byte
	if _, err = file.ReadAt(header[:], 0); err != nil {
		return nil, err
	}
	count := binary.LittleEndian.Uint64(header[16:])
	offset := binary.LittleEndian.Uint64(header[24:])
	if string(header[:8]) != string(frozenMagic[:]) || binary.LittleEndian.Uint64(header[8:]) != size || count > size/4096 || offset != frozenHeader+count*frozenEntry || offset > uint64(st.Size()) {
		return nil, fmt.Errorf("diffstore: invalid frozen package index")
	}
	index := make([]byte, count*frozenEntry)
	if len(index) > 0 {
		if _, err = file.ReadAt(index, frozenHeader); err != nil {
			return nil, err
		}
	}
	pages := make([]frozenPage, 0, count)
	next := offset
	for i := uint64(0); i < count; i++ {
		page := frozenPage{binary.LittleEndian.Uint64(index[i*frozenEntry:]), binary.LittleEndian.Uint64(index[i*frozenEntry+8:])}
		if page.block >= size/4096 || i > 0 && page.block <= pages[i-1].block {
			return nil, fmt.Errorf("diffstore: invalid frozen page order")
		}
		if page.offset != math.MaxUint64 {
			if page.offset != next || next+4096 > uint64(st.Size()) {
				return nil, fmt.Errorf("diffstore: invalid frozen payload offset")
			}
			next += 4096
		}
		pages = append(pages, page)
	}
	if next != uint64(st.Size()) {
		return nil, fmt.Errorf("diffstore: trailing dirty payload")
	}
	fd, err := unix.FcntlInt(file.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return &FrozenPages{File: os.NewFile(uintptr(fd), "checkpoint-dirty"), size: size, pages: pages}, nil
}

func (p *FrozenPages) Replay(ctx context.Context, store *Store) error {
	if uint64(store.Size()) != p.size {
		return fmt.Errorf("diffstore: replay capacity mismatch")
	}
	buf := make([]byte, MaxBatchPages*PageSize)
	defer clear(buf)
	for at := 0; at < len(p.pages); {
		if err := ctx.Err(); err != nil {
			return err
		}
		zero := p.pages[at].offset == math.MaxUint64
		end := at + 1
		for end < len(p.pages) && end-at < MaxBatchPages && (p.pages[end].offset == math.MaxUint64) == zero {
			end++
		}
		if zero {
			blocks := make([]uint64, 0, end-at)
			for _, page := range p.pages[at:end] {
				blocks = append(blocks, page.block)
			}
			if err := store.DiscardPagesForCapture(ctx, blocks); err != nil {
				return err
			}
		} else {
			batch := make([]Page, 0, end-at)
			for i, page := range p.pages[at:end] {
				b := buf[i*PageSize : (i+1)*PageSize]
				if _, err := p.File.ReadAt(b, int64(page.offset)); err != nil {
					return err
				}
				batch = append(batch, Page{Block: page.block, Data: b})
			}
			if err := store.WritePagesForCache(ctx, batch); err != nil {
				return err
			}
		}
		at = end
	}
	return nil
}

func (p *FrozenPages) Upper(store *Store) (sparse.Source, error) {
	if uint64(store.Size()) != p.size {
		return nil, fmt.Errorf("diffstore: frozen Upper capacity mismatch")
	}
	return &frozenUpper{pack: p, store: store}, nil
}

type frozenUpper struct {
	pack  *FrozenPages
	store *Store
}

func (s *frozenUpper) Size() uint64 { return s.pack.size }
func (s *frozenUpper) RunAt(off, limit uint64) (sparse.Run, error) {
	if off >= s.Size() {
		return nil, io.EOF
	}
	if limit == 0 {
		return nil, fmt.Errorf("diffstore: empty frozen range")
	}
	end := off + min(limit, s.Size()-off)
	first := off / 4096
	end = min(end, (first+MaxPresencePages)*4096)
	n := (end+4095)/4096 - first
	var presence, payload [MaxPresencePages]bool
	if err := s.store.Presence(context.Background(), first, presence[:n]); err != nil {
		return nil, err
	}
	if err := s.store.PayloadPresence(context.Background(), first, payload[:n]); err != nil {
		return nil, err
	}
	kind := func(block uint64) sparse.RunKind {
		i := sort.Search(len(s.pack.pages), func(i int) bool { return s.pack.pages[i].block >= block })
		if i < len(s.pack.pages) && s.pack.pages[i].block == block {
			if s.pack.pages[i].offset == math.MaxUint64 {
				return sparse.Zero
			}
			return sparse.Data
		}
		if !presence[block-first] {
			return sparse.Hole
		}
		if payload[block-first] {
			return sparse.Data
		}
		return sparse.Zero
	}
	k := kind(first)
	for b := first + 1; b < first+n; b++ {
		if kind(b) != k {
			end = b * 4096
			break
		}
	}
	return frozenUpperRun{s, off, end, k}, nil
}
func (s *frozenUpper) ReadAt(ctx context.Context, p []byte, off uint64) (int, error) {
	if off > s.Size() {
		return 0, io.EOF
	}
	n := min(uint64(len(p)), s.Size()-off)
	for at := uint64(0); at < n; {
		if err := ctx.Err(); err != nil {
			return int(at), err
		}
		block := (off + at) / 4096
		inner := (off + at) % 4096
		length := min(n-at, 4096-inner)
		target := p[at : at+length]
		i := sort.Search(len(s.pack.pages), func(i int) bool { return s.pack.pages[i].block >= block })
		if i < len(s.pack.pages) && s.pack.pages[i].block == block {
			page := s.pack.pages[i]
			if page.offset == math.MaxUint64 {
				clear(target)
			} else if _, err := s.pack.File.ReadAt(target, int64(page.offset+inner)); err != nil {
				return int(at), err
			}
		} else if read, err := s.store.ReadAt(target, int64(off+at)); err != nil {
			return int(at) + read, err
		}
		at += length
	}
	if n < uint64(len(p)) {
		return int(n), io.EOF
	}
	return int(n), nil
}

type frozenUpperRun struct {
	s        *frozenUpper
	off, end uint64
	kind     sparse.RunKind
}

func (r frozenUpperRun) Offset() uint64       { return r.off }
func (r frozenUpperRun) End() uint64          { return r.end }
func (r frozenUpperRun) Kind() sparse.RunKind { return r.kind }
func (r frozenUpperRun) ReadAt(ctx context.Context, p []byte, inner uint64) (int, error) {
	if inner > r.end-r.off || uint64(len(p)) > r.end-r.off-inner {
		return 0, fmt.Errorf("diffstore: frozen read outside range")
	}
	if r.kind != sparse.Data {
		clear(p)
		return len(p), ctx.Err()
	}
	return r.s.ReadAt(ctx, p, r.off+inner)
}

// FrozenDisk holds frontend admission until the capture either aborts or commits.
// The caller retains all inherited FDs until the independent holder acknowledges.
type FrozenDisk struct {
	Disk              *Disk
	Pages             *FrozenPages
	Data, Lock        *os.File
	Info              Info
	Generation        uint64
	committed, closed bool
}

func (c *Cache) pauseWorker(ctx context.Context, cow *Disk) error {
	c.mu.Lock()
	w := c.workers[cow]
	if w == nil {
		c.mu.Unlock()
		return os.ErrClosed
	}
	w.paused = true
	w.wakeLocked(true)
	for c.active[cow] {
		err := c.waitLocked(ctx)
		c.mu.Lock()
		if err != nil {
			w.paused = false
			w.wakeLocked(true)
			c.mu.Unlock()
			return err
		}
	}
	err := c.err
	if err != nil {
		w.paused = false
		w.wakeLocked(true)
	}
	c.mu.Unlock()
	return err
}
func (c *Cache) resumeWorker(cow *Disk) {
	c.mu.Lock()
	if w := c.workers[cow]; w != nil {
		w.paused = false
		w.wakeLocked(true)
	}
	c.signalLocked()
	c.mu.Unlock()
}
func (c *Disk) FreezeCheckpoint(ctx context.Context) (*FrozenDisk, error) {
	if err := c.WaitOwnership(ctx); err != nil {
		return nil, err
	}
	d, err := c.checkpointBackend()
	if err != nil {
		return nil, err
	}
	if err = c.WaitMaterialized(ctx); err != nil {
		return nil, err
	}
	c.opMu.Lock()
	if err = c.Err(); err != nil {
		c.opMu.Unlock()
		return nil, err
	}
	if err = c.cache.pauseWorker(ctx, c); err != nil {
		c.opMu.Unlock()
		return nil, err
	}
	pack, err := packFrozenPages(ctx, c)
	if err != nil {
		c.cache.resumeWorker(c)
		c.opMu.Unlock()
		return nil, err
	}
	info := d.store.Info()
	data, lock, err := d.store.FreezeWriter(ctx)
	if err != nil {
		pack.Close()
		c.cache.resumeWorker(c)
		c.opMu.Unlock()
		return nil, err
	}
	generation, err := d.store.FrozenCheckpointGeneration()
	if err != nil {
		data.Close()
		lock.Close()
		pack.Close()
		d.store.ThawWriter()
		c.cache.resumeWorker(c)
		c.opMu.Unlock()
		return nil, err
	}
	return &FrozenDisk{Disk: c, Pages: pack, Data: data, Lock: lock, Info: info, Generation: generation}, nil
}
func (f *FrozenDisk) Commit() { f.committed = true }
func (f *FrozenDisk) Abort() error {
	if f.closed {
		return nil
	}
	if f.committed {
		return fmt.Errorf("diffstore: committed frozen disk cannot resume")
	}
	backend, err := f.Disk.checkpointBackend()
	if err == nil {
		err = backend.store.ThawWriter()
	}
	f.Disk.cache.resumeWorker(f.Disk)
	f.Disk.opMu.Unlock()
	f.closed = true
	return errors.Join(err, f.Pages.Close(), f.Data.Close(), f.Lock.Close())
}

// ReleaseProducer is only valid after an independently owned holder is ready.
// It skips ordinary Close's drain; all accepted writes live in the sealed pack.
func (f *FrozenDisk) ReleaseProducer() error {
	if f.closed {
		return nil
	}
	if !f.committed {
		return fmt.Errorf("diffstore: frozen disk is not committed")
	}
	f.Disk.handedOff.Store(true)
	f.Disk.cancel()
	f.Disk.opMu.Unlock()
	f.closed = true
	return errors.Join(f.Disk.Close(), f.Pages.Close(), f.Data.Close(), f.Lock.Close())
}

// CaptureError preserves the final freeze verdict after a successful ownership transfer.
func (c *Disk) CaptureError() error {
	if c.handedOff.Load() {
		return nil
	}
	return c.Err()
}
