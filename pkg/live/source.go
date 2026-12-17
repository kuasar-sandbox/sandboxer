package live

import (
	"context"
	"fmt"
	"io"
	"sort"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

// Source retains verified metadata and known intervals across registrations.
type Source struct {
	session    *Session
	ref        string
	metadata   Metadata
	layout     []layoutRun
	ranges     *layoutCache
	verified   bool
	negotiated bool          // this HTTP/2 peer accepted range queries (session.mu)
	reg        *registration // session.mu
	borrowers  int           // session.mu
	fatal      error         // session.mu
}

func (s *Source) verifiedRanges() *layoutCache { return s.ranges }
func (s *Source) Metadata() Metadata           { return s.metadata }
func (s *Source) verifiedLayout() []layoutRun  { return s.layout }
func (s *Source) Size() uint64                 { return s.metadata.Size }
func (s *Source) PayloadCommitment() (uint64, [32]byte, bool) {
	return s.metadata.PayloadSize, [32]byte{}, false
}
func (*Source) TarStreamDigest(string) ([32]byte, bool) { return [32]byte{}, false }

func (s *Source) RunAt(offset, limit uint64) (sparse.Run, error) {
	return s.RunAtContext(context.Background(), offset, limit)
}
func (s *Source) RunAtContext(ctx context.Context, offset, limit uint64) (sparse.Run, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if offset >= s.Size() {
		return nil, io.EOF
	}
	if limit == 0 {
		return nil, fmt.Errorf("live: zero run limit")
	}
	end := offset + min(limit, s.Size()-offset)
	if s.ranges != nil {
		for {
			run, hit, err := s.ranges.find(offset, end, readPriority(ctx) == 1)
			if err != nil {
				return nil, err
			}
			if hit {
				return sourceRun{source: s, offset: offset, end: run.end, kind: run.kind}, nil
			}
			if err = s.fetchLayout(ctx, run.start, run.end); err != nil {
				return nil, err
			}
			// Even a valid prefix can end at an unverified byte boundary.
			// Recheck it before handing a run to a presence encoder.
		}
	}
	i := sort.Search(len(s.layout), func(i int) bool { return s.layout[i].end > offset })
	if i == len(s.layout) || s.layout[i].start > offset {
		return nil, fmt.Errorf("%w: missing verified layout", ErrProtocol)
	}

	return sourceRun{source: s, offset: offset, end: min(end, s.layout[i].end), kind: s.layout[i].kind}, nil
}

func (s *Source) ReadAt(ctx context.Context, buf []byte, offset uint64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(buf) == 0 && offset <= s.Size() {
		return 0, nil
	}
	if offset >= s.Size() {
		return 0, io.EOF
	}
	length := int(min(uint64(len(buf)), s.Size()-offset))
	for n := 0; n < length; {
		priority := readPriority(ctx)
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		start := offset + uint64(n)
		if priority == 0 && s.ranges != nil {
			// A direct byte read knows the exact extent. Let a single GET_RUNS
			// return its bytes when that entire extent is Data. A sparse reply
			// installs only the verified prefix, consumed by the normal loop.
			miss, hit, err := s.ranges.lookup(start, start+uint64(min(length-n, MaxRead)))
			if err != nil {
				return 0, err
			}
			if !hit {
				data, err := s.session.request(ctx, readKey{source: s, offset: start, length: uint32(miss.end - start), mode: runsOrData}, priority)
				if err != nil {
					return 0, err
				}
				if data != nil {
					n += copy(buf[n:], data)
					continue
				}
			}
		}
		run, err := s.RunAtContext(ctx, start, uint64(length-n))
		if err != nil {
			return 0, err
		}
		count := int(run.End() - run.Offset())
		if run.Kind() != sparse.Data {
			clear(buf[n : n+count])
			n += count
			continue
		}
		count = min(count, s.session.chunkSize(priority))
		if err = s.session.read(ctx, s, buf[n:n+count], offset+uint64(n), priority); err != nil {
			return 0, err
		}
		n += count
	}
	if length != len(buf) {
		return length, io.EOF
	}
	return length, nil
}

type sourceRun struct {
	source      *Source
	offset, end uint64
	kind        sparse.RunKind
}

func (r sourceRun) Offset() uint64       { return r.offset }
func (r sourceRun) End() uint64          { return r.end }
func (r sourceRun) Kind() sparse.RunKind { return r.kind }
func (r sourceRun) ReadAt(ctx context.Context, buf []byte, inner uint64) (int, error) {
	if inner > r.end-r.offset || uint64(len(buf)) > r.end-r.offset-inner {
		return 0, fmt.Errorf("live: read outside run")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if r.kind != sparse.Data {
		clear(buf)
		return len(buf), nil
	}
	return r.source.ReadAt(ctx, buf, r.offset+inner)
}

// Completed releases the upstream registration after the receiver has saved
// the normal carrier and switched its reader. Local visibility does not wait
// for RELEASED. This method adds no storage synchronization.
func (s *Source) Completed() {
	s.session.mu.Lock()
	if r := s.reg; r != nil && !r.closing {
		r.yield = true
		r.completed = true
		if r.busy == 0 {
			r.closing = true
			go r.release(0)
		}
	}
	s.session.mu.Unlock()
}

func (s *Source) Close() error {
	s.session.mu.Lock()
	if s.borrowers > 0 {
		s.borrowers--
	}
	if s.borrowers == 0 {
		if r := s.reg; r != nil && !r.closing {
			if r.opening {
				// Keep transport ownership until cleanup finishes, but prevent
				// subsequent opens from joining this cancelled registration.
				r.closing = true
				r.cancel()
				s.session.mu.Unlock()
				return nil
			}
			r.yield = true
			if r.busy == 0 {
				r.closing = true
				reason := byte(1)
				if r.completed {
					reason = 0
				}
				go r.release(reason)
			}
		}
	}
	s.session.mu.Unlock()
	return nil
}

var _ sparse.Source = (*Source)(nil)
