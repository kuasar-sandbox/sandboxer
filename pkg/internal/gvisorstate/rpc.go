//go:build linux

package gvisorstate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"time"

	"golang.org/x/sys/unix"
)

type response struct {
	Success bool            `json:"success"`
	Err     string          `json:"err"`
	Result  json.RawMessage `json:"result"`
}

type rejected string

func (r rejected) Error() string { return string(r) }

type endpoint struct {
	path   string
	socket os.FileInfo
}

func closeFiles(files []*os.File) {
	for _, f := range files {
		_ = f.Close()
	}
}

// Use a fresh connection per call. Bind all commands, including a retry
// following a lost reply, to the same instance's private control socket.
func (e endpoint) call(ctx context.Context, method string, arg any, send []*os.File, want int) (string, []*os.File, error) {
	current, err := os.Lstat(e.path)
	if err != nil {
		return "", nil, err
	}
	if !os.SameFile(e.socket, current) || current.Mode()&os.ModeSocket == 0 {
		return "", nil, errors.New("gvisor: control socket replaced")
	}
	data, err := json.Marshal(struct {
		Method string `json:"method"`
		Arg    any    `json:"arg"`
	}{method, arg})
	if err != nil {
		return "", nil, err
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", e.path)
	if err != nil {
		return "", nil, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return "", nil, err
		}
	}
	c := conn.(*net.UnixConn)
	var rights []byte
	if len(send) > 0 {
		fds := make([]int, len(send))
		for i, f := range send {
			fds[i] = int(f.Fd())
		}
		rights = unix.UnixRights(fds...)
	}
	n, oob, err := c.WriteMsgUnix(data, rights, nil)
	runtime.KeepAlive(send)
	if err != nil {
		return "", nil, err
	}
	if n != len(data) || oob != len(rights) {
		return "", nil, io.ErrShortWrite
	}
	var buf [4096]byte
	control := make([]byte, unix.CmsgSpace(4*8))
	n, oob, flags, _, err := c.ReadMsgUnix(buf[:], control)
	if err != nil {
		return "", nil, err
	}
	var files []*os.File
	defer func() { closeFiles(files) }()
	msgs, err := unix.ParseSocketControlMessage(control[:oob])
	if err != nil {
		return "", nil, err
	}
	for _, msg := range msgs {
		fds, err := unix.ParseUnixRights(&msg)
		if err != nil {
			return "", nil, err
		}
		for _, raw := range fds {
			unix.CloseOnExec(raw)
			files = append(files, os.NewFile(uintptr(raw), method))
		}
	}
	if flags&(unix.MSG_CTRUNC|unix.MSG_TRUNC) != 0 {
		return "", nil, errors.New("gvisor: truncated control reply")
	}
	var reply response
	r := io.LimitReader(io.MultiReader(bytes.NewReader(buf[:n]), c), 64<<10)
	if err := json.NewDecoder(r).Decode(&reply); err != nil {
		return "", nil, fmt.Errorf("gvisor: %s reply: %w", method, err)
	}
	if !reply.Success {
		if reply.Err == "" {
			return "", nil, errors.New("gvisor: malformed control response")
		}
		return "", nil, rejected(fmt.Sprintf("gvisor: %s: %s", method, reply.Err))
	}
	if len(files) != want {
		return "", nil, fmt.Errorf("gvisor: %s returned %d descriptors, want %d", method, len(files), want)
	}
	var result string
	if method == "containerManager.KuasarPrepare" || method == "containerManager.KuasarDecide" {
		if err := json.Unmarshal(reply.Result, &result); err != nil {
			return "", nil, err
		}
	}
	out := files
	files = nil
	return result, out, nil
}

func (e endpoint) lifecycle(ctx context.Context, method string) error {
	_, _, err := e.call(ctx, "containerManager."+method, struct{}{}, nil, 0)
	return err
}

func (c *Capture) decision(ctx context.Context, action string) (string, error) {
	phase, _, err := c.control.call(ctx, "containerManager.KuasarDecide", struct {
		Epoch  uint64
		Action string
	}{c.epoch, action}, nil, 0)
	return phase, err
}

// Query the same epoch until the transition has settled. A transient
// connection loss never authorizes a second capture or an outer Resume.
func (c *Capture) settle(ctx context.Context) (string, error) {
	for {
		phase, err := c.decision(ctx, "query")
		if err == nil && phase != "preparing" && phase != "aborting" {
			return phase, nil
		}
		var refusal rejected
		if errors.As(err, &refusal) {
			return "", err
		}
		select {
		case <-ctx.Done():
			return "", errors.Join(ctx.Err(), err)
		case <-time.After(20 * time.Millisecond):
		}
	}
}
