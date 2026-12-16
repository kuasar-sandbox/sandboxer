package diffstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore/internal/versioned"
)

var ErrOwnershipPending = errors.New("diffstore: checkpoint disk ownership pending")

// FollowingDisk describes one immutable Upper. Opening it does not open or probe
// the active DIFF. The caller owns Base; the Disk takes ownership of Upper.
type FollowingDisk struct {
	Path         string
	CheckpointID string
	DiffID       string
	BaseID       string
	Size         int64
	Upper        ExportView
}

type followingDiff struct {
	mu      sync.RWMutex
	spec    FollowingDisk
	options diskOptions
	active  *checkpointDiff
	changed bool
	closed  bool
	failure error
	ready   chan struct{}
	once    sync.Once
}

func OpenFollowingDisk(spec FollowingDisk, base BlockReader, raw ...DiskOption) (*Disk, error) {
	if spec.Path == "" || spec.CheckpointID == "" || spec.DiffID == "" || spec.Size <= 0 || spec.Size%cowBlockSize != 0 || spec.Upper == nil || spec.Upper.Size() != uint64(spec.Size) {
		return nil, errors.New("diffstore: invalid following disk")
	}
	options, err := parseDiskOptions(raw)
	if err != nil {
		return nil, err
	}
	if options.checkpoint == nil || options.checkpoint.diffID != spec.DiffID || options.checkpoint.baseID != spec.BaseID {
		return nil, errors.New("diffstore: following disk identity mismatch")
	}
	d := &followingDiff{spec: spec, options: options, ready: make(chan struct{})}
	bitmap, err := d.scanDirtyBlocks()
	if err != nil {
		return nil, errors.Join(err, d.Close())
	}
	return attachDisk(d, nil, bitmap, base, options)
}

func (d *followingDiff) Size() int64                               { return d.spec.Size }
func (d *followingDiff) name() string                              { return d.spec.Path }
func (d *followingDiff) initialized() <-chan struct{}              { return nil }
func (d *followingDiff) waitInitialized(ctx context.Context) error { return ctx.Err() }
func (d *followingDiff) policy() batchPolicy {
	return batchPolicy{materialPages: maxWritebackPages, writebackDataPages: maxWritebackPages}
}
func (d *followingDiff) err() error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return os.ErrClosed
	}
	if d.failure != nil {
		return d.failure
	}
	if d.active != nil {
		return d.active.err()
	}
	return nil
}
func (d *followingDiff) pending() bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.active == nil
}
func (d *followingDiff) backend() (*checkpointDiff, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return nil, os.ErrClosed
	}
	if d.failure != nil {
		return nil, d.failure
	}
	if d.active == nil {
		return nil, ErrOwnershipPending
	}
	return d.active, nil
}
func (d *followingDiff) wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-d.ready:
	}
	_, err := d.backend()
	return err
}
func (d *followingDiff) markModified(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return os.ErrClosed
	}
	if d.failure != nil {
		return d.failure
	}
	if d.active != nil {
		return d.active.markModified(ctx)
	}
	d.changed = true
	return nil
}
func (d *followingDiff) ReadAt(p []byte, off int64) (int, error) {
	return d.ReadAtContext(context.Background(), p, off)
}
func (d *followingDiff) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return 0, os.ErrClosed
	}
	if d.failure != nil {
		return 0, d.failure
	}
	if d.active != nil {
		return d.active.ReadAt(p, off)
	}
	if off < 0 {
		return 0, io.EOF
	}
	return d.spec.Upper.ReadAt(ctx, p, uint64(off))
}
func (d *followingDiff) withDirectRead(n int, off int64, consume func([]byte) error) error {
	return d.withDirectReadContext(context.Background(), n, off, consume)
}
func (d *followingDiff) withDirectReadContext(ctx context.Context, n int, off int64, consume func([]byte) error) error {
	if n <= 0 || n > maxDiffScratchSize {
		return errors.New("diffstore: unbounded following read")
	}
	p := make([]byte, n)
	defer clear(p)
	if err := readBackendFullAt(ctx, d, p, off); err != nil {
		return err
	}
	return consume(p)
}
func (d *followingDiff) WriteAt(p []byte, off int64) (int, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return 0, os.ErrClosed
	}
	if d.active == nil {
		return 0, ErrOwnershipPending
	}
	return d.active.WriteAt(p, off)
}
func (d *followingDiff) writePages(ctx context.Context, p []pageWrite) error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return os.ErrClosed
	}
	if d.active == nil {
		return ErrOwnershipPending
	}
	return d.active.writePages(ctx, p)
}
func (d *followingDiff) discard(ctx context.Context, off, n int64) error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return os.ErrClosed
	}
	if d.active == nil {
		return ErrOwnershipPending
	}
	return d.active.discard(ctx, off, n)
}
func (d *followingDiff) Sync() error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return os.ErrClosed
	}
	if d.active == nil {
		return ErrOwnershipPending
	}
	return d.active.Sync()
}
func (d *followingDiff) cleanupWriteFailure(p []pageWrite) error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.active == nil {
		return ErrOwnershipPending
	}
	return d.active.cleanupWriteFailure(p)
}
func (d *followingDiff) scanDirtyBlocks() ([]uint64, error) {
	if src, ok := d.spec.Upper.(interface {
		PresenceBitmap(context.Context) ([]byte, error)
	}); ok {
		p, err := src.PresenceBitmap(context.Background())
		if err != nil {
			return nil, err
		}
		if p != nil {
			return frontendBitmap(p, d.spec.Size)
		}
	}
	// Compatibility path for providers with a complete sparse layout only.
	result := make([]uint64, (d.spec.Size/cowBlockSize+63)/64)
	for off := uint64(0); off < uint64(d.spec.Size); {
		r, err := d.upperRun(context.Background(), off, uint64(d.spec.Size)-off)
		if err != nil {
			return nil, err
		}
		if r.Kind() != sparse.Hole {
			setBitmapRange(result, off/cowBlockSize, r.End()/cowBlockSize)
		}
		off = r.End()
	}
	return result, nil
}

func (d *followingDiff) upperRun(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	r, err := versioned.RunAtContext(ctx, d.spec.Upper, off, limit)
	if err != nil {
		return nil, err
	}
	if r == nil || r.Offset() != off || r.End() <= off || r.End()%cowBlockSize != 0 || r.End()-off > limit || r.Kind() > sparse.Data {
		return nil, errors.New("diffstore: invalid frozen Upper layout")
	}
	return r, nil
}

func (d *followingDiff) payloadPresence(ctx context.Context, start uint64, dst []bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return os.ErrClosed
	}
	if d.active != nil {
		return d.active.payloadPresence(ctx, start, dst)
	}
	if start > uint64(d.spec.Size/cowBlockSize) || uint64(len(dst)) > uint64(d.spec.Size/cowBlockSize)-start {
		return io.EOF
	}
	for len(dst) > 0 {
		off := start * cowBlockSize
		r, err := d.upperRun(ctx, off, uint64(min(len(dst), MaxPresencePages))*cowBlockSize)
		if err != nil {
			return err
		}
		count := (r.End() - off) / cowBlockSize
		for i := range dst[:count] {
			dst[i] = r.Kind() == sparse.Data
		}
		start += count
		dst = dst[count:]
	}
	return nil
}
func (d *followingDiff) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	d.closed = true
	d.once.Do(func() { close(d.ready) })
	if d.active != nil {
		return d.active.Close()
	}
	return d.spec.Upper.Close()
}

// WaitOwnership must run before guest freeze or acquisition of capture locks.
func (c *Disk) WaitOwnership(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.following == nil {
		return ctx.Err()
	}
	return c.following.wait(ctx)
}
func (c *Disk) ownershipPending() bool  { return c.following != nil && c.following.pending() }
func (c *Disk) checkpointCapable() bool { return c.versions != nil || c.following != nil }

// FailOwnership wakes blocked cache admissions and persistence requests. An
// unavailable predecessor is an explicit failure, never a fallback to Base.
func (c *Disk) FailOwnership(err error) {
	if c.following == nil || err == nil {
		return
	}
	d := c.following
	d.mu.Lock()
	if d.active != nil || d.closed {
		d.mu.Unlock()
		return
	}
	d.failure = err
	d.once.Do(func() { close(d.ready) })
	d.mu.Unlock()
	c.cache.mu.Lock()
	report := c.cache.failLocked(err)
	c.cache.mu.Unlock()
	if report != nil {
		report(err)
	}
}

// TakeoverDisks validates the complete group under its directory owner before
// enabling any worker. generations comes from verified member completion records,
// not a notification. No frontend/stripe/cache lock is acquired while opening
// writers, so a cache-full writer cannot prevent takeover.
func TakeoverDisks(ctx context.Context, owner *DirectoryOwner, disks []*Disk, generations map[string]uint64, beforeActivate ...func() error) error {
	if owner == nil || len(disks) == 0 {
		return errors.New("diffstore: missing takeover group")
	}
	if err := owner.Validate(); err != nil {
		return err
	}
	type entry struct {
		c *Disk
		d *followingDiff
		b *checkpointDiff
	}
	entries := make([]entry, 0, len(disks))
	seen := map[string]bool{}
	success := false
	defer func() {
		if !success {
			for _, e := range entries {
				_ = e.b.Close()
			}
		}
	}()
	for _, c := range disks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if c == nil || c.following == nil {
			return errors.New("diffstore: non-following takeover member")
		}
		d := c.following
		if seen[d.spec.DiffID] || generations[d.spec.DiffID] == 0 {
			return errors.New("diffstore: duplicate or unverified takeover member")
		}
		seen[d.spec.DiffID] = true
		if filepath.Clean(filepath.Dir(d.spec.Path)) != filepath.Join(owner.Directory, "diffs") {
			return errors.New("diffstore: takeover outside owned directory")
		}
		store, err := Open(d.spec.Path, checkpointStoreOptions(d.options, d.spec.Size, d.spec.Path))
		if err != nil {
			return err
		}
		b := wrapCheckpointDiff(store, d.spec.Path)
		entries = append(entries, entry{c, d, b})
		info := store.Info()
		if info.DiffID != d.spec.DiffID || info.BaseID != d.spec.BaseID || info.LogicalSize != d.spec.Size || !store.CanResume(d.spec.CheckpointID) {
			return errors.New("diffstore: takeover head/identity mismatch")
		}
		view, err := store.Export(ctx, d.spec.CheckpointID)
		if err != nil {
			return err
		}
		valid := view.FrozenGeneration() == generations[d.spec.DiffID]
		err = view.Close()
		if err != nil {
			return err
		}
		if !valid {
			return errors.New("diffstore: takeover generation mismatch")
		}
	}
	// Serialize groups sharing members in stable identity order.
	sort.Slice(entries, func(i, j int) bool { return entries[i].d.spec.DiffID < entries[j].d.spec.DiffID })
	for _, e := range entries {
		e.d.mu.Lock()
	}
	locked := true
	unlock := func() {
		if locked {
			for i := len(entries) - 1; i >= 0; i-- {
				entries[i].d.mu.Unlock()
			}
			locked = false
		}
	}
	defer unlock()
	for _, e := range entries {
		if e.d.closed || e.d.active != nil || e.d.failure != nil {
			return errors.New("diffstore: stale takeover")
		}
	}
	for _, e := range entries {
		if e.d.changed {
			if err := e.b.markModified(ctx); err != nil {
				return err
			}
		}
	}
	for _, e := range entries {
		// All reads of the old Upper are drained under mu before closing its pin.
		if err := e.d.spec.Upper.Close(); err != nil {
			return fmt.Errorf("diffstore: close frozen Upper: %w", err)
		}
	}
	for _, fn := range beforeActivate {
		if err := fn(); err != nil {
			return err
		}
	}
	for _, e := range entries {
		e.d.active = e.b
	}
	success = true
	// Never take cache.mu under backend locks. Finish every worker transition
	// before publishing readiness, so an immediate capture cannot be unpaused
	// by a delayed wake from this takeover (including across distinct caches).
	unlock()
	for _, e := range entries {
		e.c.cache.resumeWorker(e.c)
	}
	for _, e := range entries {
		e.d.once.Do(func() { close(e.d.ready) })
	}
	return nil
}

func (d *followingDiff) closePending() (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.active != nil {
		return false, nil
	}
	if d.closed {
		return true, nil
	}
	d.closed = true
	d.once.Do(func() { close(d.ready) })
	var err error
	if d.changed {
		err = ErrOwnershipPending
	}
	return true, errors.Join(err, d.spec.Upper.Close())
}
