package carrier

import (
	"context"
	"encoding/binary"
	"errors"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

func DiskRole(role string) bool {
	return role == "E" || role == "overlay" || role == "image"
}

var ErrLayout = errors.New("invalid sparse layout")

// LayoutWindowEnd caps a prefix without inventing a mid-page boundary.
// Keep exact short requests, and advance to at least the next page when
// the adaptive stride shrinks after a sector-sized Zero or Data run.
func LayoutWindowEnd(start, end, width uint64) uint64 {
	if end-start <= width {
		return end
	}
	if stop := (start + width) &^ 4095; stop > start {
		return stop
	}
	return start + min(end-start, 4096-start%4096)
}

// EncodeRuns emits a contiguous prefix in the common Holder/Live RUNS format.
// After a short run, grow the next lookup from the observed stride. Repeated
// wide lookups of a fragmented DIFF would rescan the same index many times.
// A nonzero alignment is only required by the local checkpoint disk protocol.
func EncodeRuns(ctx context.Context, src sparse.Source, start, end uint64, maxRuns int, alignment uint64) ([]byte, uint64, error) {
	if start >= end || end > src.Size() {
		return nil, start, ErrLayout
	}
	b := make([]byte, 10, 10+9*min(16, maxRuns))
	binary.BigEndian.PutUint64(b, start)
	count := 0
	limit := end - start
	for count < maxRuns && start < end {
		if err := ctx.Err(); err != nil {
			return nil, start, err
		}
		r, err := RunAtContext(ctx, src, start, limit)
		if err != nil {
			return nil, start, err
		}
		if r == nil || r.Offset() != start || r.End() <= start || r.End()-start > limit || r.Kind() > sparse.Data || alignment != 0 && r.End()%alignment != 0 {
			return nil, start, ErrLayout
		}
		length := r.End() - start
		b = append(b, byte(r.Kind()))
		b = binary.BigEndian.AppendUint64(b, length)
		count++
		// A single short prefix can precede a very long Hole. Give the
		// second run a full probe. After that, keep fragmented scans
		// narrow, expanding faster only if we consumed the entire stride.
		// Keep the local page protocol at its existing 2x stride from
		// the first run, so its total index work stays within 3 windows.
		growth := uint64(2)
		if alignment == 0 && length == limit {
			growth = 16
		}
		start = r.End()
		limit = end - start
		if (alignment != 0 || count >= 2) && length < limit/growth {
			limit = LayoutWindowEnd(start, end, growth*length) - start
		}
	}
	binary.BigEndian.PutUint16(b[8:10], uint16(count))
	return b, start, nil
}
