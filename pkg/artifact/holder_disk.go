package artifact

import (
	"context"
	"fmt"
	"math"
	"sync"

	"golang.org/x/sys/unix"
)

// A fixed holder batch shares encoded-byte reservations. Completed writes
// are already reflected by Statfs; only in-flight writes reserve free space.
var liveReceiving = struct {
	sync.Mutex
	disk map[uint64]uint64
}{disk: map[uint64]uint64{}}

// A reservation accounts encoded bytes of this attempt against the owner's
// budget. The filesystem reservation covers only writes currently in flight:
// completed writes are already reflected by Statfs and must not be counted twice.
type liveDiskBudget struct {
	directory                string
	diskBudget, diskReserved uint64
}

type liveDiskReservation struct {
	owner   *liveDiskBudget
	device  uint64
	written uint64 // liveReceiving.Mutex, includes writes in flight
}

func (o *liveDiskBudget) beginReceiveDisk() (*liveDiskReservation, error) {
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
		// failed-attempt cleanup and the holder retry loop return their space first.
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
