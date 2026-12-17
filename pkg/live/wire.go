// Package live serves immutable sparse artifacts over authenticated, multiplexed
// connections. Sources supplied by publishers must support concurrent random
// reads; the weaker sequential sparse.Source contract is not sufficient.
package live

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"unicode/utf8"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

const (
	MaxRead      = 256 << 10
	MaxJSON      = 16 << 10
	MaxFrame     = 9 + 8 + MaxRead
	MaxPending   = 16
	MaxRuns      = 1024
	Authority    = "live-publish:443"
	ArtifactPath = "/v1/artifact"
)

type Op byte

const (
	RegisterOp Op = 1 + iota
	MetaOp
	PromoteOp
	RunsOp
	ReadOp
	DataOp
	ErrorOp
	CancelOp
	ReleaseOp
	ReleasedOp
	getRunsOp
)

var ErrProtocol = errors.New("live: stream protocol error")

type Frame struct {
	Op      Op
	ID      uint64
	Payload []byte
}

func ReadFrame(r io.Reader) (Frame, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return Frame{}, err
	}
	n := binary.BigEndian.Uint32(header[:])
	if n < 9 || n > MaxFrame {
		return Frame{}, fmt.Errorf("%w: frame length %d", ErrProtocol, n)
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return Frame{}, err
	}
	return Frame{Op: Op(b[0]), ID: binary.BigEndian.Uint64(b[1:9]), Payload: b[9:]}, nil
}

func WriteFrame(w io.Writer, f Frame) error {
	if len(f.Payload) > MaxFrame-9 {
		return fmt.Errorf("%w: oversized frame", ErrProtocol)
	}
	var header [13]byte
	binary.BigEndian.PutUint32(header[:4], uint32(9+len(f.Payload)))
	header[4] = byte(f.Op)
	binary.BigEndian.PutUint64(header[5:], f.ID)
	if err := writeFull(w, header[:]); err != nil {
		return err
	}
	return writeFull(w, f.Payload)
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(data) {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

// decodeObject validates presence separately from Go zero values. Protocol
// objects are flat; nested objects/arrays, null, duplicate and unknown fields
// are not extensions to v1.
func decodeObject(raw []byte, value any, required []string, optional ...string) error {
	if len(raw) > MaxJSON || !utf8.Valid(raw) {
		return fmt.Errorf("%w: invalid JSON size or UTF-8", ErrProtocol)
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	t, err := d.Token()
	if err != nil || t != json.Delim('{') {
		return fmt.Errorf("%w: expected JSON object", ErrProtocol)
	}
	allowed := make(map[string]bool, len(required)+len(optional))
	for _, k := range required {
		allowed[k] = true
	}
	for _, k := range optional {
		allowed[k] = true
	}
	seen := make(map[string]bool, len(allowed))
	for d.More() {
		t, err = d.Token()
		if err != nil {
			return fmt.Errorf("%w: %v", ErrProtocol, err)
		}
		k, ok := t.(string)
		if !ok || !allowed[k] || seen[k] {
			return fmt.Errorf("%w: unknown or duplicate field %q", ErrProtocol, k)
		}
		seen[k] = true
		var field json.RawMessage
		if err = d.Decode(&field); err != nil {
			return fmt.Errorf("%w: %v", ErrProtocol, err)
		}
		field = bytes.TrimSpace(field)
		if len(field) == 0 || bytes.Equal(field, []byte("null")) || field[0] == '{' || field[0] == '[' {
			return fmt.Errorf("%w: invalid field %s", ErrProtocol, k)
		}
	}
	if _, err = d.Token(); err != nil {
		return fmt.Errorf("%w: %v", ErrProtocol, err)
	}
	if _, err = d.Token(); err != io.EOF {
		return fmt.Errorf("%w: trailing JSON", ErrProtocol)
	}
	for _, k := range required {
		if !seen[k] {
			return fmt.Errorf("%w: missing field %s", ErrProtocol, k)
		}
	}
	if err = json.Unmarshal(raw, value); err != nil {
		return fmt.Errorf("%w: %v", ErrProtocol, err)
	}
	return nil
}

func serviceRef(ref string) error {
	r, err := manifest.ParseRef(ref)
	if err != nil || r.Scheme != manifest.RefSchemeLive || r.Source != "" || !r.Runtime.IsZero() || r.String() != ref {
		return fmt.Errorf("%w: expected canonical live service reference", ErrProtocol)
	}
	return nil
}

type Registration struct {
	Ref        string `json:"ref"`
	Priority   uint8  `json:"priority,omitempty"`
	HaveLayout bool   `json:"haveLayout,omitempty"`
}

func parseRegistration(f Frame) (Registration, error) {
	var r Registration
	if f.Op != RegisterOp || f.ID != 0 {
		return r, ErrProtocol
	}
	if err := decodeObject(f.Payload, &r, []string{"ref"}, "priority", "haveLayout"); err != nil {
		return r, err
	}
	if r.Priority > 1 {
		return r, ErrProtocol
	}
	return r, serviceRef(r.Ref)
}

type Metadata struct {
	Ref         string `json:"ref"`
	Role        string `json:"role"`
	Entry       string `json:"entry"`
	Size        uint64 `json:"size"`
	PayloadSize uint64 `json:"payloadSize"`
}

func (m Metadata) Validate() error {
	if err := serviceRef(m.Ref); err != nil {
		return err
	}
	switch m.Role {
	case "E", "S", "image", "overlay", "memory":
	default:
		return fmt.Errorf("%w: invalid role %q", ErrProtocol, m.Role)
	}
	if m.Entry == "" || !utf8.ValidString(m.Entry) || m.PayloadSize > m.Size {
		return fmt.Errorf("%w: invalid artifact metadata", ErrProtocol)
	}
	return nil
}

func parseMetadata(f Frame) (Metadata, error) {
	var m Metadata
	if f.Op != MetaOp || f.ID != 0 {
		return m, ErrProtocol
	}
	if err := decodeObject(f.Payload, &m, []string{"ref", "role", "entry", "size", "payloadSize"}); err != nil {
		return m, err
	}
	return m, m.Validate()
}

type layoutRun struct {
	kind       sparse.RunKind
	start, end uint64
}

func parseRuns(f Frame, start, size uint64) ([]layoutRun, uint64, error) {
	if f.Op != RunsOp || f.ID != 0 || len(f.Payload) < 10 {
		return nil, start, ErrProtocol
	}
	b := f.Payload
	count := int(binary.BigEndian.Uint16(b[8:10]))
	if binary.BigEndian.Uint64(b[:8]) != start || count == 0 || count > MaxRuns || len(b) != 10+9*count {
		return nil, start, ErrProtocol
	}
	runs := make([]layoutRun, 0, count)
	for i := 10; i < len(b); i += 9 {
		kind, n := sparse.RunKind(b[i]), binary.BigEndian.Uint64(b[i+1:i+9])
		if kind > sparse.Data || n == 0 || start >= size || n > size-start {
			return nil, start, ErrProtocol
		}
		runs = append(runs, layoutRun{kind: kind, start: start, end: start + n})
		start += n
	}
	return runs, start, nil
}

type requestMode uint8

const (
	dataOnly requestMode = iota
	runsOnly
	runsOrData // foreground GET_RUNS may satisfy a contiguous Data read inline
)

type readRequest struct {
	offset   uint64
	length   uint32
	priority uint8
}

func parseRead(f Frame) (readRequest, error) {
	if f.Op != ReadOp || f.ID == 0 || len(f.Payload) != 13 {
		return readRequest{}, ErrProtocol
	}
	r := readRequest{binary.BigEndian.Uint64(f.Payload[:8]), binary.BigEndian.Uint32(f.Payload[8:12]), f.Payload[12]}
	if r.priority > 1 {
		return r, ErrProtocol
	}
	return r, nil
}

func readFrame(id uint64, r readRequest) Frame {
	b := make([]byte, 13)
	binary.BigEndian.PutUint64(b[:8], r.offset)
	binary.BigEndian.PutUint32(b[8:12], r.length)
	b[12] = r.priority
	return Frame{Op: ReadOp, ID: id, Payload: b}
}

func jsonFrame(op Op, id uint64, v any) (Frame, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return Frame{}, err
	}
	if len(b) > MaxJSON {
		return Frame{}, fmt.Errorf("%w: oversized JSON", ErrProtocol)
	}
	return Frame{Op: op, ID: id, Payload: b}, nil
}

type protocolError struct {
	Code string `json:"code"`
}

func errorFrame(id uint64, code string) Frame {
	f, _ := jsonFrame(ErrorOp, id, protocolError{code})
	return f
}
