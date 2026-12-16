package live

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
	"unicode/utf8"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
)

// GateFrame is local control traffic. It is never multiplexed with artifact data.
type GateFrame byte

const (
	GatePrepare GateFrame = 1 + iota
	GateReady
	GateGo
	GateAbort
)

type GateSelection struct {
	SandboxID    string `json:"sandboxID"`
	CheckpointID string `json:"checkpointID"`
	DiskName     string `json:"diskName,omitempty"`
}

func validGateLength(kind GateFrame, n uint32) bool {
	switch kind {
	case GatePrepare:
		return n > 4 && n <= config.MaxPortableConfigBytes
	case GateReady:
		return n > 0 && n <= config.MaxPortableConfigBytes
	case GateGo:
		return n > 8 && n <= config.MaxPortableConfigBytes+(16<<10)+8
	case GateAbort:
		return n == 0
	}
	return false
}

// EncodeGate returns a single message suitable for one SCM_RIGHTS transfer.
// PREPARE and GO both carry the remainder of the original admission budget.
func EncodeGate(kind GateFrame, body []byte, deadline time.Time) ([]byte, error) {
	if len(body) > config.MaxPortableConfigBytes+(16<<10)+8 {
		return nil, errors.New("Live control frame too large")
	}
	size := len(body)
	var remaining uint32
	if kind == GatePrepare || kind == GateGo {
		ms := time.Until(deadline).Milliseconds()
		if ms <= 0 || ms > 1<<32-1 {
			return nil, errors.New("invalid Live control budget")
		}
		remaining = uint32(ms)
		size += 4
	}
	if !validGateLength(kind, uint32(size)) {
		return nil, errors.New("invalid Live control frame")
	}
	out := make([]byte, 0, 5+size)
	out = append(out, byte(kind))
	out = binary.BigEndian.AppendUint32(out, uint32(size))
	if remaining != 0 {
		out = binary.BigEndian.AppendUint32(out, remaining)
	}
	return append(out, body...), nil
}

// ReadGate consumes exactly one frame in the expected phase. A partial GO
// must never release a data connection. The caller owns the read deadline.
func ReadGate(r io.Reader, expected GateFrame) ([]byte, time.Time, error) {
	return readGate(r, expected, nil)
}

func readGate(r io.Reader, expected GateFrame, applyBudget func(time.Time) error) ([]byte, time.Time, error) {
	var header [5]byte
	var deadline time.Time
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, deadline, err
	}
	kind := GateFrame(header[0])
	n := binary.BigEndian.Uint32(header[1:])
	if !validGateLength(kind, n) || kind != expected {
		return nil, deadline, fmt.Errorf("unexpected Live control frame %d (%d bytes)", kind, n)
	}
	if kind == GatePrepare || kind == GateGo {
		var raw [4]byte
		if _, err := io.ReadFull(r, raw[:]); err != nil {
			return nil, deadline, err
		}
		ms := binary.BigEndian.Uint32(raw[:])
		if ms == 0 {
			return nil, deadline, errors.New("expired Live control budget")
		}
		deadline = time.Now().Add(time.Duration(ms) * time.Millisecond)
		if applyBudget != nil {
			if err := applyBudget(deadline); err != nil {
				return nil, deadline, err
			}
		}
		n -= 4
	}
	data := make([]byte, n)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, deadline, err
	}
	if kind == GateReady || kind == GatePrepare {
		if !utf8.Valid(data) || !json.Valid(data) {
			return nil, deadline, errors.New("invalid Live control JSON")
		}
	}
	return data, deadline, nil
}

// PrepareGate is called after the launcher has received the first byte and
// the attached descriptor together. Direct SDK users may pass an intact frame.
func PrepareGate(control net.Conn, receivedType bool) (GateSelection, time.Time, error) {
	var selection GateSelection
	var r io.Reader = control
	if receivedType {
		r = io.MultiReader(bytes.NewReader([]byte{byte(GatePrepare)}), control)
	}
	body, deadline, err := readGate(r, GatePrepare, control.SetDeadline)
	if err != nil {
		return selection, deadline, err
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&selection); err != nil || selection.SandboxID == "" || selection.CheckpointID == "" {
		return selection, deadline, errors.New("invalid Live selection")
	}
	return selection, deadline, nil
}

// ReleaseGate sends the public projection and waits for the admitting
// process to commit. It copies the complete opaque response only after GO.
// Neither connection is shut down, even on failure.
func ReleaseGate(control, data net.Conn, ready []byte, deadline time.Time) error {
	if err := control.SetDeadline(deadline); err != nil {
		return err
	}
	frame, err := EncodeGate(GateReady, ready, time.Time{})
	if err != nil {
		return err
	}
	if err = writeFull(control, frame); err != nil {
		return err
	}
	response, until, err := readGate(control, GateGo, func(until time.Time) error {
		if until.Before(deadline) {
			return control.SetReadDeadline(until)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if until.After(deadline) {
		until = deadline
	}
	if !time.Now().Before(until) {
		return errors.New("Live admission expired")
	}
	if err = data.SetDeadline(until); err != nil {
		return err
	}
	if err = writeFull(data, response); err != nil {
		return err
	}
	return data.SetDeadline(time.Time{})
}
