// Package holder owns local immutable content sessions. A session binds one
// artifact once and multiplexes range reads on the same abstract Unix socket.
package holder

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"unicode/utf8"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

const Version = 1
const MaxJSON = 64 << 10
const MaxRead = live.MaxRead
const MaxPending = live.MaxPending
const maxLayout = 10 + 9*live.MaxRuns

// Disk OPEN uses one presence bit per logical page. Only mapped ranges
// require a second, bounded query to distinguish Data from explicit Zero.
const diskPageSize = 4096
const diskWindowPages = 256

var ErrProtocol = errors.New("holder: PROTOCOL")
var ErrStale = errors.New("holder: STALE")
var ErrDeleted = errors.New("holder: DELETED")
var ErrDeleting = errors.New("holder: DELETING")
var ErrInUse = errors.New("holder: IN_USE")
var ErrConflict = errors.New("holder: CONFLICT")
var ErrUnavailable = errors.New("holder: UNAVAILABLE")
var ErrNotFound = errors.New("holder: NOT_FOUND")
var ErrIntegrity = errors.New("holder: INTEGRITY")
var ErrRange = errors.New("holder: RANGE")

type Provider struct {
	Ref  string                    `json:"ref"`
	Peer *resource.ProcessIdentity `json:"peer,omitempty"`
}

type Metadata struct {
	Role        string `json:"role"`
	Entry       string `json:"entry"`
	Size        uint64 `json:"size"`
	PayloadSize uint64 `json:"payloadSize"`
}

func (m Metadata) Validate() error {
	entries := map[string]string{"E": "sandbox", "S": "snapshot", "image": "image", "overlay": "overlay", "memory": "memory"}
	if entries[m.Role] == "" || entries[m.Role] != m.Entry || !utf8.ValidString(m.Entry) || m.PayloadSize > m.Size {
		return ErrProtocol
	}
	return nil
}

type message struct {
	Version    int       `json:"version,omitempty"`
	Type       string    `json:"type"`
	ArtifactID string    `json:"artifact_id,omitempty"`
	ID         *uint64   `json:"id,omitempty"`
	Offset     *uint64   `json:"offset,omitempty"`
	Length     uint32    `json:"length,omitempty"`
	Bytes      uint32    `json:"bytes,omitempty"`
	Provider   *Provider `json:"provider,omitempty"`
	Metadata   *Metadata `json:"metadata,omitempty"`
	Code       string    `json:"code,omitempty"`
	SaveError  string    `json:"save_error,omitempty"`
}

func writeFrame(w io.Writer, m message, body []byte) error {
	if int(m.Bytes) != len(body) {
		return ErrProtocol
	}
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if len(b) > MaxJSON {
		return ErrProtocol
	}
	var header [4]byte
	binary.LittleEndian.PutUint32(header[:], uint32(len(b)))
	// A Unix socket can send the complete frame with writev. Keep the caller
	// frame lock across this operation, without copying the payload into a
	// second contiguous frame or waking the peer once per frame segment.
	if _, ok := w.(*net.UnixConn); ok {
		parts := net.Buffers{header[:], b, body}
		n, err := parts.WriteTo(w)
		if err == nil && n != int64(len(header)+len(b)+len(body)) {
			return io.ErrShortWrite
		}
		return err
	}
	for _, part := range [][]byte{header[:], b, body} {
		for len(part) > 0 {
			n, err := w.Write(part)
			if err != nil {
				return err
			}
			if n <= 0 || n > len(part) {
				return io.ErrShortWrite
			}
			part = part[n:]
		}
	}
	return nil
}

func readHeader(r io.Reader) (message, error) {
	var h [4]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return message{}, err
	}
	n := binary.LittleEndian.Uint32(h[:])
	if n == 0 || n > MaxJSON {
		return message{}, ErrProtocol
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return message{}, err
	}
	if !utf8.Valid(b) {
		return message{}, ErrProtocol
	}
	// Presence and duplicate checks keep zero offsets distinct from omitted
	// fields and reject ambiguous headers before allocating a payload buffer.
	fields := map[string]json.RawMessage{}
	tokens := json.NewDecoder(bytes.NewReader(b))
	if token, err := tokens.Token(); err != nil || token != json.Delim('{') {
		return message{}, ErrProtocol
	}
	for tokens.More() {
		token, err := tokens.Token()
		if err != nil {
			return message{}, ErrProtocol
		}
		key, ok := token.(string)
		if !ok {
			return message{}, ErrProtocol
		}
		if _, duplicate := fields[key]; duplicate {
			return message{}, ErrProtocol
		}
		var value json.RawMessage
		if err = tokens.Decode(&value); err != nil || bytes.Equal(value, []byte("null")) {
			return message{}, ErrProtocol
		}
		fields[key] = value
	}
	if _, err := tokens.Token(); err != nil {
		return message{}, ErrProtocol
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var m message
	if err := dec.Decode(&m); err != nil {
		return m, fmt.Errorf("%w: %v", ErrProtocol, err)
	}
	if dec.Decode(new(any)) != io.EOF {
		return m, ErrProtocol
	}
	allowed := map[string]bool{"type": true}
	var required []string
	switch m.Type {
	case "open", "open-disk", "delete", "save-status":
		required = []string{"version", "artifact_id"}
		if m.Version != Version || m.ArtifactID == "" {
			return m, ErrProtocol
		}
	case "get-layout":
		required = []string{"id", "offset", "length"}
		if m.ID == nil || m.Offset == nil || *m.Offset%diskPageSize != 0 || m.Length == 0 || m.Length%diskPageSize != 0 || m.Length > diskPageSize*diskWindowPages {
			return m, ErrProtocol
		}
	case "read":
		required = []string{"id", "offset", "length"}
		if m.ID == nil || m.Offset == nil || m.Length == 0 || m.Length > MaxRead {
			return m, ErrProtocol
		}
	case "source":
		required = []string{"provider"}
		allowed["metadata"] = true
		if m.Provider == nil || m.Provider.Ref == "" {
			return m, ErrProtocol
		}
		if m.Metadata != nil && m.Metadata.Validate() != nil {
			return m, ErrProtocol
		}
	case "layout":
		required = []string{"bytes"}
	case "presence":
		required = []string{"offset", "bytes"}
	case "disk-layout", "data":
		required = []string{"id", "bytes"}
	case "error":
		required = []string{"code"}
		allowed["id"] = true
		if m.Code == "" {
			return m, ErrProtocol
		}
	case "save-state":
		allowed["save_error"] = true
	case "deleted":
	default:
		return m, ErrProtocol
	}
	for _, key := range required {
		allowed[key] = true
		if _, ok := fields[key]; !ok {
			return m, ErrProtocol
		}
	}
	for key := range fields {
		if !allowed[key] {
			return m, ErrProtocol
		}
	}
	if m.Type == "data" {
		if m.ID == nil || m.Bytes == 0 || m.Bytes > MaxRead {
			return m, ErrProtocol
		}
	} else if m.Type == "presence" {
		if m.Offset == nil || m.Bytes == 0 || m.Bytes > MaxRead {
			return m, ErrProtocol
		}
	} else if m.Type == "layout" || m.Type == "disk-layout" {
		if m.Bytes < 19 || m.Bytes > maxLayout {
			return m, ErrProtocol
		}
	} else if m.Bytes != 0 {
		return m, ErrProtocol
	}
	return m, nil
}

type layoutRun struct {
	start, end uint64
	kind       sparse.RunKind
}

func decodeLayout(b []byte, start, size uint64) ([]layoutRun, uint64, error) {
	if len(b) < 10 {
		return nil, start, ErrProtocol
	}
	n := int(binary.BigEndian.Uint16(b[8:10]))
	if binary.BigEndian.Uint64(b[:8]) != start || n == 0 || n > live.MaxRuns || len(b) != 10+n*9 {
		return nil, start, ErrProtocol
	}
	out := make([]layoutRun, 0, n)
	for i := 10; i < len(b); i += 9 {
		kind, length := sparse.RunKind(b[i]), binary.BigEndian.Uint64(b[i+1:i+9])
		if kind > sparse.Data || length == 0 || start >= size || length > size-start {
			return nil, start, ErrProtocol
		}
		out = append(out, layoutRun{start, start + length, kind})
		start += length
	}
	return out, start, nil
}

func encodeLayouts(ctx context.Context, source sparse.Source, emit func([]byte) error) error {
	for start := uint64(0); start < source.Size(); {
		b, next, err := encodeLayoutRange(ctx, source, start, source.Size(), false)
		if err != nil {
			return err
		}
		if err = emit(b); err != nil {
			return err
		}
		start = next
	}
	return nil
}

// A disk request covers at most diskWindowPages whole pages, so even
// alternating Data and Zero pages fit into a single response. After a short
// run, limit lookahead to twice its length. This bounds total index work
// instead of repeatedly traversing the entire remaining fragmented range.
func encodeLayoutRange(ctx context.Context, source sparse.Source, start, end uint64, disk bool) ([]byte, uint64, error) {
	b := make([]byte, 10, maxLayout)
	binary.BigEndian.PutUint64(b[:8], start)
	runAt := source.RunAt
	if stream, ok := source.(interface {
		RunAtContext(context.Context, uint64, uint64) (sparse.Run, error)
	}); ok {
		runAt = func(off, limit uint64) (sparse.Run, error) { return stream.RunAtContext(ctx, off, limit) }
	}
	count := 0
	limit := end - start
	for count < live.MaxRuns && start < end {
		if err := ctx.Err(); err != nil {
			return nil, start, err
		}
		r, err := runAt(start, limit)
		if err != nil {
			return nil, start, err
		}
		if r == nil || r.Offset() != start || r.End() <= start || r.End()-start > limit || r.Kind() > sparse.Data || disk && r.End()%diskPageSize != 0 {
			return nil, start, ErrProtocol
		}
		length := r.End() - start
		b = append(b, byte(r.Kind()))
		b = binary.BigEndian.AppendUint64(b, length)
		count++
		start = r.End()
		limit = end - start
		if disk {
			limit = min(limit, 2*length)
		}
	}
	binary.BigEndian.PutUint16(b[8:10], uint16(count))
	return b, start, nil
}

func errorCode(err error) string {
	var remote *live.ArtifactError
	if errors.As(err, &remote) {
		switch remote.Code {
		case "NOT_FOUND", "INTEGRITY", "STALE", "RANGE", "CONFLICT", "UNAVAILABLE", "PROTOCOL":
			return remote.Code
		case "BUSY":
			return "UNAVAILABLE"
		}
	}
	if errors.Is(err, os.ErrNotExist) {
		return "NOT_FOUND"
	}
	if errors.Is(err, live.ErrNewConnection) {
		return "UNAVAILABLE"
	}
	if errors.Is(err, live.ErrScopeChanged) {
		return "STALE"
	}
	if errors.Is(err, live.ErrAuthentication) {
		return "CONFLICT"
	}
	if errors.Is(err, live.ErrProtocol) {
		return "PROTOCOL"
	}
	for _, e := range []struct {
		err  error
		code string
	}{{ErrNotFound, "NOT_FOUND"}, {ErrIntegrity, "INTEGRITY"}, {ErrRange, "RANGE"}, {ErrProtocol, "PROTOCOL"}, {ErrStale, "STALE"}, {ErrDeleted, "DELETED"}, {ErrDeleting, "DELETING"}, {ErrInUse, "IN_USE"}, {ErrConflict, "CONFLICT"}, {ErrUnavailable, "UNAVAILABLE"}} {
		if errors.Is(err, e.err) {
			return e.code
		}
	}
	return "IO"
}

func codeError(code string) error {
	switch code {
	case "NOT_FOUND":
		return ErrNotFound
	case "INTEGRITY":
		return ErrIntegrity
	case "RANGE":
		return ErrRange
	case "PROTOCOL", "VERSION":
		return ErrProtocol
	case "STALE":
		return ErrStale
	case "DELETED":
		return ErrDeleted
	case "DELETING":
		return ErrDeleting
	case "IN_USE":
		return ErrInUse
	case "CONFLICT":
		return ErrConflict
	case "UNAVAILABLE":
		return ErrUnavailable
	}
	return fmt.Errorf("holder: %s", code)
}
