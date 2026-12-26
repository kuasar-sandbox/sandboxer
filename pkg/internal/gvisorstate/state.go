//go:build linux

// Package gvisorstate binds Sentry's retained MemoryFile to Sandboxer's
// existing memory layers. The caller owns the group transaction and is
// responsible for authenticating the checkpoint and selecting the build.
package gvisorstate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

const (
	abi      = "kuasar-sentry-v1"
	maxJSON  = 16 << 20
	maxBytes = maxJSON / 4 * 3
)

var (
	controlID = regexp.MustCompile("^[0-9a-f]{32}$")
	buildID   = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$")
)

// Info is supplied by the trusted launcher. Budget is in bytes. ControlID
// identifies the existing guest session and grants no host capability.
type Info struct {
	Build     string `json:"build"`
	ControlID string `json:"control_id"`
	CPUs      int    `json:"cpus"`
	Capacity  uint64 `json:"capacity_bytes"`
	Budget    uint64 `json:"budget"`
}

type config struct {
	ABI  string `json:"abi"`
	Arch string `json:"arch"`
	Size uint64 `json:"memory_file_bytes"`
	Info
}

type state struct {
	Checkpoint []byte `json:"checkpoint"`
	Meta       []byte `json:"pages_meta"`
}

func (i Info) validate() error {
	if !controlID.MatchString(i.ControlID) || !buildID.MatchString(i.Build) || i.Budget == 0 || i.Budget > i.Capacity || i.CPUs <= 0 || i.Capacity > maxSize || i.Capacity%page != 0 || i.Budget%page != 0 {
		return errors.New("gvisor: invalid build, control session or byte budget")
	}
	return nil
}

func decode(data []byte, v any) error {
	if len(data) == 0 || len(data) > maxJSON {
		return errors.New("gvisor: invalid JSON size")
	}
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("gvisor: %w", err)
	}
	canonical, err := json.Marshal(v)
	if err != nil || !bytes.Equal(canonical, data) {
		return errors.New("gvisor: noncanonical checkpoint JSON")
	}
	return nil
}

// Identity is constant throughout one memory ancestry. Per-capture
// pressure budgets are intentionally excluded from compatibility checks.
type Identity struct {
	Build     string
	ControlID string
	CPUs      int
	Capacity  uint64
}

func (i Info) Identity() Identity {
	return Identity{Build: i.Build, ControlID: i.ControlID, CPUs: i.CPUs, Capacity: i.Capacity}
}

func parseConfig(data []byte) (config, error) {
	var cfg config
	if err := decode(data, &cfg); err != nil {
		return config{}, err
	}
	if cfg.ABI != abi || cfg.Arch != "amd64" || cfg.Size == 0 || cfg.Size > maxSize || cfg.Size%chunk != 0 {
		return config{}, errors.New("gvisor: incompatible checkpoint ABI, architecture or page domain")
	}
	if err := cfg.Info.validate(); err != nil {
		return config{}, err
	}
	return cfg, nil
}

// MemoryIdentity checks a historical carrier without reading its CPU state
// or opening any page source. Size comes from its resolved memory descriptor.
func MemoryIdentity(data []byte, size uint64) (Identity, error) {
	cfg, err := parseConfig(data)
	if err != nil {
		return Identity{}, err
	}
	if cfg.Size != size {
		return Identity{}, errLayout
	}
	return cfg.Info.Identity(), nil
}

// Inspect verifies the private ABI before allocating a page reader.
func Inspect(configJSON []byte, build string) (Info, uint64, error) {
	cfg, err := parseConfig(configJSON)
	if err != nil {
		return Info{}, 0, err
	}
	if cfg.Build != build {
		return Info{}, 0, errors.New("gvisor: incompatible checkpoint build")
	}
	return cfg.Info, cfg.Size, nil
}

// Encode generates the two private sections of a V1 S. Parent is nil at
// first capture. It does not read any inherited pages.
func (c *Capture) Encode(info Info, parent *Images) error {
	if err := info.validate(); err != nil {
		return err
	}
	if c.layout == nil || c.File == nil || c.phase != "prepared" {
		return errors.New("gvisor: capture is not prepared")
	}
	if parent != nil && parent.Info.Identity() != info.Identity() {
		return errors.New("gvisor: parent has a different Sentry build or control session")
	}
	view, err := c.layout.view(c.size, parent)
	if err != nil {
		return err
	}
	cfg, err := json.Marshal(config{ABI: abi, Arch: "amd64", Size: c.size, Info: info})
	if err != nil {
		return err
	}
	data, err := json.Marshal(c.state)
	if err != nil {
		return err
	}
	if len(cfg) > maxJSON || len(data) > maxJSON {
		return errors.New("gvisor: checkpoint exceeds V1 JSON limit")
	}
	c.ConfigJSON, c.StateJSON, c.View = cfg, data, view
	return nil
}

// Image is the byte-only interface of the private checkpoint bridge.
type Image interface {
	io.ReaderAt
	Size() int64
}
type Images struct {
	Info                    Info
	Size                    uint64
	Checkpoint, Meta, Pages Image
	layout                  *layout
}

// Open validates the envelope without consuming any memory pages. Pages must
// address the complete, layered MemoryFile at logical offsets. The caller
// must check its length against Size and retain it for the Sentry lifetime.
func Open(configJSON, stateJSON []byte, build string, pages io.ReaderAt) (*Images, error) {
	info, size, err := Inspect(configJSON, build)
	if err != nil {
		return nil, err
	}
	if pages == nil {
		return nil, errors.New("gvisor: missing memory source")
	}
	if p, ok := pages.(interface{ Size() uint64 }); ok && p.Size() != size {
		return nil, errLayout
	}
	if p, ok := pages.(interface{ Size() int64 }); ok && p.Size() != int64(size) {
		return nil, errLayout
	}
	var st state
	if err := decode(stateJSON, &st); err != nil {
		return nil, err
	}
	if len(st.Checkpoint) == 0 {
		return nil, errors.New("gvisor: missing execution state")
	}
	l, err := decodeLayout(st.Meta, size)
	if err != nil {
		return nil, err
	}
	return &Images{Info: info, Size: size, Checkpoint: bytes.NewReader(st.Checkpoint), Meta: bytes.NewReader(st.Meta), Pages: &pageStream{l, pages}, layout: l}, nil
}

type pageStream struct {
	*layout
	pages io.ReaderAt
}

func (s *pageStream) Size() int64 { return int64(s.total) }

func (s *pageStream) ReadAt(buf []byte, offset int64) (int, error) {
	if offset < 0 {
		return 0, errors.New("gvisor: negative page stream offset")
	}
	if len(buf) == 0 {
		return 0, nil
	}
	off := uint64(offset)
	n := 0
	for i := s.index(off); i < len(s.spans) && n < len(buf); i++ {
		r := s.spans[i]
		delta := off - r.stream
		count := min(uint64(len(buf)-n), r.length-delta)
		dst := buf[n : n+int(count)]
		if r.source == special {
			copy(dst, s.vvar[delta:delta+count])
		} else {
			m, err := s.pages.ReadAt(dst, int64(r.offset+delta))
			if err != nil && !(m == len(dst) && err == io.EOF) {
				return n + m, err
			}
			if m != len(dst) {
				return n + m, io.ErrUnexpectedEOF
			}
		}
		n += len(dst)
		off += count
	}
	if n != len(buf) {
		return n, io.EOF
	}
	return n, nil
}

// CheckCoverage verifies that layering resolved every committed page to data
// or an explicit zero. RunAt reads metadata only. A hole in the final layer
// is a missing source and must not be silently supplied as zero.
func (img *Images) CheckCoverage(ctx context.Context, source sparse.Source) error {
	if source == nil || source.Size() != img.Size {
		return errLayout
	}
	for _, r := range img.layout.spans {
		if r.source == special {
			continue
		}
		end := r.offset + r.length
		for off := r.offset; off < end; {
			if err := ctx.Err(); err != nil {
				return err
			}
			run, err := source.RunAt(off, end-off)
			if err != nil {
				return err
			}
			if run == nil || run.Offset() != off || run.End() <= off || run.End() > end ||
				(run.Kind() != sparse.Zero && run.Kind() != sparse.Data) {
				return fmt.Errorf("gvisor: missing committed page source at %#x", off)
			}
			off = run.End()
		}
	}
	return nil
}
