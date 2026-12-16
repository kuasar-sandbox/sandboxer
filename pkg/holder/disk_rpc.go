package holder

import (
	"bytes"
	"context"
	"io"
	"sort"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

func diskPresenceBytes(size uint64) (uint64, error) {
	if size == 0 || size%diskPageSize != 0 || size > 32<<30 {
		return 0, ErrProtocol
	}
	return (size/diskPageSize + 7) / 8, nil
}

// Offsets in presence frames count bitmap bytes. The total is derived
// locally from the validated disk size, never supplied by a frame.
func readDiskPresence(r io.Reader, size uint64) ([]byte, error) {
	n, err := diskPresenceBytes(size)
	if err != nil {
		return nil, err
	}
	p := make([]byte, n)
	for at := uint64(0); at < uint64(len(p)); {
		m, err := readHeader(r)
		if err != nil {
			return nil, err
		}
		if m.Type != "presence" || *m.Offset != at || uint64(m.Bytes) > uint64(len(p))-at {
			return nil, ErrProtocol
		}
		end := at + uint64(m.Bytes)
		if _, err = io.ReadFull(r, p[at:end]); err != nil {
			return nil, err
		}
		at = end
	}
	if err := validateDiskPresence(size, p); err != nil {
		return nil, err
	}
	return p, nil
}

func (s *rpcSource) PresenceBitmap(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return bytes.Clone(s.presence), nil
}

func (s *rpcSource) mapped(block uint64) bool {
	return s.presence[block/8]&(1<<(block%8)) != 0
}

// A disk request covers only pages intersecting the caller's range.
// Cache one immutable window for consecutive calls over fragmented runs.
// Neither the source mutex nor a transport slot is held between calls.
func (s *rpcSource) diskRun(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	first := off / diskPageSize
	last := min(first+diskWindowPages, (off+limit+diskPageSize-1)/diskPageSize)
	if !s.mapped(first) {
		end := first + 1
		for end < last && !s.mapped(end) {
			end++
		}
		return rpcRun{s, off, min(off+limit, end*diskPageSize), sparse.Hole}, nil
	}
	s.mu.Lock()
	runs := s.window
	s.mu.Unlock()
	start, end := first*diskPageSize, last*diskPageSize
	if len(runs) > 0 && off >= runs[0].start && off < runs[len(runs)-1].end {
		i := sort.Search(len(runs), func(i int) bool { return runs[i].end > off })
		// The window edge is not a run boundary. A shorter lookup must
		// never truncate a later READ inside a previously advertised run.
		if i+1 < len(runs) || runs[i].end >= end {
			return rpcRun{s, off, min(off+limit, runs[i].end), runs[i].kind}, nil
		}
	}
	b, err := s.request(ctx, "get-layout", start, uint32(end-start))
	if err != nil {
		return nil, err
	}
	decoded, covered, err := decodeLayout(b, start, end)
	if err != nil || covered != end {
		return nil, ErrProtocol
	}
	runs = decoded[:0]
	for _, run := range decoded {
		if run.end%diskPageSize != 0 {
			return nil, ErrProtocol
		}
		for page := run.start / diskPageSize; page < run.end/diskPageSize; page++ {
			if s.mapped(page) != (run.kind != sparse.Hole) {
				return nil, ErrConflict
			}
		}
		if n := len(runs); n > 0 && runs[n-1].kind == run.kind {
			runs[n-1].end = run.end
		} else {
			runs = append(runs, run)
		}
	}
	s.mu.Lock()
	s.window = runs
	s.mu.Unlock()
	return rpcRun{s, off, min(off+limit, runs[0].end), runs[0].kind}, nil
}
