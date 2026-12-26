//go:build linux

package gvisorstate

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"google.golang.org/protobuf/encoding/protowire"
)

// The pinned Sentry records its application MemoryFile in 1 GiB chunks.
// Bound the bitmap cost before allocating anything proportional to that file.
const (
	page    = memory.DirtyPageSize
	chunk   = 1 << 30
	maxSize = 1 << 40
	local   = math.MaxUint64
	special = math.MaxUint64 - 1
)

var errLayout = errors.New("gvisor: invalid retained memory layout")

type record struct {
	stream, length, offset, source uint64
}
type layout struct {
	spans []record
	vvar  []byte
	total uint64
}

// The only protobuf this adapter decodes is the first length-prefixed
// MemoryFileMetadataProto in pages_meta.img. Sentry consumes the remainder.
func decodeLayout(meta []byte, size uint64) (*layout, error) {
	if size == 0 || size > maxSize || size%chunk != 0 || len(meta) < 8 {
		return nil, errLayout
	}
	n := binary.LittleEndian.Uint64(meta)
	if n > uint64(len(meta)-8) {
		return nil, errLayout
	}
	pb := meta[8 : 8+n]
	var ext []byte
	var chunks uint64
	version := false
	for rest := pb; len(rest) > 0; {
		field, wire, k := protowire.ConsumeTag(rest)
		if k < 0 {
			return nil, errLayout
		}
		rest = rest[k:]
		switch field {
		case 1:
			v, m := protowire.ConsumeVarint(rest)
			if version || wire != protowire.VarintType || m < 0 || v != 1 {
				return nil, errLayout
			}
			version = true
			rest = rest[m:]
		case 2, 3, 4, 5, 6, 7, 8, 50001:
			b, m := protowire.ConsumeBytes(rest)
			if wire != protowire.BytesType || m < 0 {
				return nil, errLayout
			}
			rest = rest[m:]
			if field == 2 {
				chunks++
			}
			if field == 50001 {
				if ext != nil || len(b) == 0 {
					return nil, errLayout
				}
				ext = b
			}
		default:
			return nil, errLayout
		}
	}
	if !version || chunks != size/chunk || len(ext) < 24+int(page) || string(ext[:8]) != "K2MAP001" {
		return nil, errLayout
	}
	get := binary.LittleEndian.Uint64
	records := ext[24 : uint64(len(ext))-page]
	if get(ext[16:]) != page || len(records)%32 != 0 || get(ext[8:]) != uint64(len(records)/32) {
		return nil, errLayout
	}
	l := &layout{spans: make([]record, 0, len(records)/32)}
	var end uint64
	for len(records) > 0 {
		r := record{get(records), get(records[8:]), get(records[16:]), get(records[24:])}
		records = records[32:]
		if r.stream != l.total || r.length == 0 || r.length%page != 0 || r.offset%page != 0 || r.offset < end || r.offset > size || r.length > size-r.offset {
			return nil, errLayout
		}
		switch r.source {
		case local:
		case special:
			if r.length != page || l.vvar != nil {
				return nil, errLayout
			}
			l.vvar = ext[uint64(len(ext))-page:]
		default:
			if r.source%page != 0 || r.source > size-r.length {
				return nil, errLayout
			}
		}
		l.total += r.length
		end = r.offset + r.length
		l.spans = append(l.spans, r)
	}
	if l.vvar == nil || !l.matchesAccounting(pb, size) {
		return nil, errLayout
	}
	return l, nil
}

// Cross-check the stream and the kernel's committed ranges in linear time.
// A forged extension must not redirect reads to unrelated MemoryFile pages.
func (l *layout) matchesAccounting(pb []byte, size uint64) bool {
	var last, stream uint64
	i := 0
	for len(pb) > 0 {
		field, wire, k := protowire.ConsumeTag(pb)
		if k < 0 {
			return false
		}
		pb = pb[k:]
		if field != 3 {
			m := protowire.ConsumeFieldValue(field, wire, pb)
			if m < 0 {
				return false
			}
			pb = pb[m:]
			continue
		}
		data, m := protowire.ConsumeBytes(pb)
		if m < 0 {
			return false
		}
		pb = pb[m:]
		var values [6]uint64
		var seen uint32
		for len(data) > 0 {
			f, t, a := protowire.ConsumeTag(data)
			if a < 0 || t != protowire.VarintType || f < 1 || f > 5 || seen&(1<<f) != 0 {
				return false
			}
			seen |= 1 << f
			v, b := protowire.ConsumeVarint(data[a:])
			if b < 0 {
				return false
			}
			values[f] = v
			data = data[a+b:]
		}
		start, end := values[1], values[2]
		if start < last || start >= end || end > size || start%page != 0 || end%page != 0 || values[5] > 1 {
			return false
		}
		last = end
		if values[5] == 0 {
			continue
		}
		for start < end {
			if i >= len(l.spans) {
				return false
			}
			r := l.spans[i]
			if r.offset != start || r.length > end-start {
				return false
			}
			stream += r.length
			start += r.length
			i++
		}
	}
	return i == len(l.spans) && stream == l.total
}

func (l *layout) index(off uint64) int {
	return sort.Search(len(l.spans), func(i int) bool {
		r := l.spans[i]
		return r.stream+r.length > off
	})
}

// Parent offsets are relative to the prior compact stream, while the public
// layer chain uses logical MemoryFile offsets. Inheritance is valid only if
// they refer to identical logical pages throughout the run.
func (l *layout) inherits(r record) bool {
	for i := l.index(r.source); r.length > 0; i++ {
		if i >= len(l.spans) {
			return false
		}
		p := l.spans[i]
		delta := r.source - p.stream
		if p.source == special || delta >= p.length || p.offset+delta != r.offset {
			return false
		}
		n := min(r.length, p.length-delta)
		r.length -= n
		r.source += n
		r.offset += n
	}
	return true
}

func (l *layout) view(size uint64, parent *Images) (*memory.CaptureView, error) {
	if parent != nil && (parent.Size != size || parent.layout == nil) {
		return nil, fmt.Errorf("gvisor: changed MemoryFile geometry")
	}
	materialized, _ := memory.NewDirty(size)
	inherited, _ := memory.NewDirty(size)
	released, _ := memory.NewDirty(size)
	if parent != nil {
		for _, p := range parent.layout.spans {
			if err := released.Mark(p.offset, p.length); err != nil {
				return nil, err
			}
		}
	}
	for _, r := range l.spans {
		switch r.source {
		case local:
			if err := materialized.Mark(r.offset, r.length); err != nil {
				return nil, err
			}
		case special:
			// VVAR is in the immutable metadata, never the live timer page.
			if err := released.Mark(r.offset, r.length); err != nil {
				return nil, err
			}
		default:
			if parent == nil || !parent.layout.inherits(r) {
				return nil, fmt.Errorf("gvisor: inconsistent parent page at %#x", r.offset)
			}
			if err := inherited.Mark(r.offset, r.length); err != nil {
				return nil, err
			}
		}
	}
	m, h, z := materialized.Snapshot(), inherited.Snapshot(), released.Snapshot()
	for i := range z {
		z[i] &^= m[i] | h[i]
	}
	return &memory.CaptureView{Size: size, Materialized: m, Dirty: append([]byte(nil), m...), Released: z}, nil
}
