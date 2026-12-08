package artifact

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"golang.org/x/sys/unix"
)

// Eight process-wide sequential receivers each issue at most one 64 KiB
// background READ at a time. Per-owner concurrency is independently bounded.
// Foreground I/O never takes these admission tokens.
var liveReceiving = struct {
	sync.Mutex
	workers chan struct{}
	disk    map[uint64]uint64
}{workers: make(chan struct{}, 8), disk: map[uint64]uint64{}}

// A reservation accounts encoded bytes of this attempt against the owner's
// budget. The filesystem reservation covers only writes currently in flight:
// completed writes are already reflected by Statfs and must not be counted twice.
type liveDiskReservation struct {
	owner   *LiveOwner
	device  uint64
	written uint64 // liveReceiving.Mutex, includes writes in flight
}

func (o *LiveOwner) beginReceiveDisk() (*liveDiskReservation, error) {
	var st unix.Stat_t
	if err := unix.Stat(o.directory, &st); err != nil {
		return nil, err
	}
	return &liveDiskReservation{owner: o, device: st.Dev}, nil
}

func (r *liveDiskReservation) reserve(ctx context.Context, count int) (func(int), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	liveReceiving.Lock()
	defer liveReceiving.Unlock()
	var fs unix.Statfs_t
	if err := unix.Statfs(r.owner.directory, &fs); err != nil {
		return nil, err
	}
	return r.reserveLocked(uint64(count), fs.Bavail*uint64(fs.Bsize))
}

func (r *liveDiskReservation) reserveLocked(need, available uint64) (func(int), error) {
	o := r.owner
	if liveReceiving.disk[r.device] > available || need > available-liveReceiving.disk[r.device] {
		return nil, fmt.Errorf("Live carrier write needs %d bytes, filesystem available=%d: %w", need, available, unix.ENOSPC)
	}
	if o.diskBudget != 0 && (o.diskReserved > o.diskBudget || need > o.diskBudget-o.diskReserved) {
		// Waiting with partial carriers could deadlock every receiver. The normal
		// failed-attempt cleanup and bounded ENOSPC retry return their space first.
		return nil, fmt.Errorf("Live carrier write exceeds disk budget %d: %w", o.diskBudget, unix.ENOSPC)
	}
	if need > math.MaxUint64-o.diskReserved {
		return nil, unix.ENOSPC
	}
	o.diskReserved += need
	r.written += need
	liveReceiving.disk[r.device] += need
	return func(written int) {
		liveReceiving.Lock()
		defer liveReceiving.Unlock()
		unused := need - uint64(written)
		r.written -= unused
		o.diskReserved -= unused
		liveReceiving.disk[r.device] -= need
		if liveReceiving.disk[r.device] == 0 {
			delete(liveReceiving.disk, r.device)
		}
	}, nil
}

func (r *liveDiskReservation) release() {
	liveReceiving.Lock()
	defer liveReceiving.Unlock()
	r.owner.diskReserved -= r.written
	r.written = 0
}

type liveCountingSource struct {
	sparse.Source
	bytes *atomic.Uint64
}

func (s *liveCountingSource) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	n, err := s.Source.ReadAt(ctx, b, off)
	s.bytes.Add(uint64(n))
	return n, err
}
func (s *liveCountingSource) RunAt(off, limit uint64) (sparse.Run, error) {
	r, err := s.Source.RunAt(off, limit)
	if err != nil {
		return nil, err
	}
	return liveCountingRun{s, r}, nil
}

type liveCountingRun struct {
	source *liveCountingSource
	sparse.Run
}

func (r liveCountingRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	n, err := r.Run.ReadAt(ctx, b, off)
	r.source.bytes.Add(uint64(n))
	return n, err
}

// LiveReceiveStatus reports logical completion, without implying crash or power
// failure durability. Source and binding identify the precise resolver route.
type LiveReceiveStatus struct {
	Source, Binding, Ref, Phase, LastError string
	Bytes                                  uint64
	QueuedAt, StartedAt, CompletedAt       int64
	Attempts                               int
}

func (o *LiveOwner) Status() []LiveReceiveStatus {
	o.mu.Lock()
	defer o.mu.Unlock()
	result := make([]LiveReceiveStatus, 0, len(o.record.Entries))
	for key, saved := range o.record.Entries {
		state := LiveReceiveStatus{Source: saved.Source, Binding: saved.Binding, Ref: saved.Input, Phase: "queued", LastError: saved.Error, Bytes: saved.Bytes, QueuedAt: saved.QueuedAt, StartedAt: saved.StartedAt, CompletedAt: saved.CompletedAt, Attempts: saved.Attempts}
		if saved.Metadata.Ref == "" {
			state.Phase = "metadata"
		} else if saved.StartedAt != 0 {
			state.Phase = "receiving"
		}
		if saved.Error != "" {
			state.Phase = "failed"
		}
		if entry := o.entries[key]; entry != nil {
			if !o.readOnly {
				state.Bytes = entry.bytes.Load()
			}
			if entry.local {
				state.Phase = "local"
			}
		}
		if saved.Received != nil && o.readOnly {
			state.Phase = "local"
		}
		if saved.Released {
			state.Phase = "released"
		}
		result = append(result, state)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Binding != result[j].Binding {
			return result[i].Binding < result[j].Binding
		}
		return result[i].Ref < result[j].Ref
	})
	return result
}
