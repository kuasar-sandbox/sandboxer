package artifact

import (
	"context"
	"errors"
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
	changed chan struct{}
}{workers: make(chan struct{}, 8), disk: map[uint64]uint64{}, changed: make(chan struct{})}

func (o *LiveOwner) reserveReceiveDisk(ctx context.Context, source sparse.Source) (func(), error) {
	// Count only the already-verified layout, never read payload for admission.
	// Include bounded encoding/index overhead. Holes and explicit zero runs
	// require no full-size carrier reservation in the ordinary sparse sinks.
	need := uint64(1 << 20)
	for off := uint64(0); off < source.Size(); {
		run, err := source.RunAt(off, source.Size()-off)
		if err != nil {
			return nil, err
		}
		if run == nil || run.Offset() != off || run.End() <= off || run.End() > source.Size() {
			return nil, errors.New("Live receive has invalid layout")
		}
		growth := uint64(64)
		if run.Kind() == sparse.Data {
			growth += run.End() - off
		}
		if math.MaxUint64-need < growth {
			return nil, fmt.Errorf("Live disk budget overflow: %w", unix.ENOSPC)
		}
		need += growth
		off = run.End()
	}
	var st unix.Stat_t
	if err := unix.Stat(o.directory, &st); err != nil {
		return nil, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var fs unix.Statfs_t
		if err := unix.Statfs(o.directory, &fs); err != nil {
			return nil, err
		}
		available := fs.Bavail * uint64(fs.Bsize)
		limit := available
		if o.diskBudget != 0 {
			limit = min(limit, o.diskBudget)
		}
		if need > limit {
			return nil, fmt.Errorf("Live carrier needs %d budget bytes, available=%d: %w", need, limit, unix.ENOSPC)
		}
		liveReceiving.Lock()
		if o.diskReserved <= limit-need && liveReceiving.disk[st.Dev] <= available-need {
			o.diskReserved += need
			liveReceiving.disk[st.Dev] += need
			liveReceiving.Unlock()
			return sync.OnceFunc(func() {
				liveReceiving.Lock()
				defer liveReceiving.Unlock()
				o.diskReserved -= need
				liveReceiving.disk[st.Dev] -= need
				if liveReceiving.disk[st.Dev] == 0 {
					delete(liveReceiving.disk, st.Dev)
				}
				close(liveReceiving.changed)
				liveReceiving.changed = make(chan struct{})
			}), nil
		}
		changed := liveReceiving.changed
		liveReceiving.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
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
