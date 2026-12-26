package tapfd

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"

	vsw "github.com/kuasar-sandbox/connector/pkg/tapfd"
	"golang.org/x/sys/unix"
)

// TUNSETIFF can create a link. Bind only a named, existing TAP, then check
// that the same interface is still present. Its owner controls its lifetime.
func openEthernet(name string) (*os.File, error) {
	before, err := net.InterfaceByName(name)
	if err != nil {
		return nil, err
	}
	if before.Flags&net.FlagUp == 0 {
		return nil, fmt.Errorf("tap %s is down", name)
	}
	f, err := vsw.OpenTap(name, unix.IFF_NO_PI)
	if err != nil {
		return nil, err
	}
	after, err := net.InterfaceByName(name)
	if err != nil || after.Index != before.Index || after.Flags&net.FlagUp == 0 {
		f.Close()
		return nil, fmt.Errorf("tap %s changed during open", name)
	}
	if err := checkEthernet(f); err != nil {
		f.Close()
		return nil, err
	}
	// A persistent device can retain a previous virtio owner's offloads.
	if err := unix.IoctlSetInt(int(f.Fd()), unix.TUNSETOFFLOAD, 0); err != nil {
		f.Close()
		return nil, fmt.Errorf("disable TAP offloads: %w", err)
	}
	return f, nil
}

func checkEthernet(f *os.File) error {
	req, err := unix.NewIfreq("")
	if err != nil {
		return err
	}
	if err := unix.IoctlIfreq(int(f.Fd()), unix.TUNGETIFF, req); err != nil {
		return fmt.Errorf("TUNGETIFF: %w", err)
	}
	const mask = unix.IFF_TUN | unix.IFF_TAP | unix.IFF_NO_PI | unix.IFF_VNET_HDR | unix.IFF_MULTI_QUEUE
	if req.Uint16()&mask != unix.IFF_TAP|unix.IFF_NO_PI {
		return fmt.Errorf("expected single raw Ethernet TAP, flags %#x", req.Uint16())
	}
	return nil
}

// The released Connector decoder deliberately drops unknown fields. Inspect
// framing in the same recvmsg as the rights, then use its payload parser for
// standard metadata. Omitted framing retains the legacy virtio contract.
func parseHandoff(buf []byte, ethernet bool) (*vsw.PortMetadata, error) {
	payload, err := vsw.StripOKResponse(buf)
	if err != nil {
		return nil, err
	}
	line, _, ok := bytes.Cut(payload, []byte{0})
	if !ok {
		return nil, errors.New("recvmsg: unterminated TAPFD metadata")
	}
	var framing string
	for field := range strings.FieldsSeq(string(line)) {
		key, value, _ := strings.Cut(field, "=")
		if key == "framing" {
			if framing != "" || value == "" {
				return nil, errors.New("duplicate or empty TAP framing")
			}
			framing = value
		}
	}
	if ethernet && framing != "ethernet" || !ethernet && framing != "" && framing != "virtio" {
		return nil, fmt.Errorf("tapfd: incompatible framing %q (ethernet requested=%t)", framing, ethernet)
	}
	return vsw.ParsePayload(payload)
}

// Always take ownership of all installed rights before inspecting the data,
// including for MSG_CTRUNC, malformed metadata and failed negotiation.
func recvFd(conn *net.UnixConn, ethernet bool) (taps []*os.File, ns *os.File, meta Metadata, err error) {
	var buf [vsw.MaxPayloadSize + 1]byte
	oob := make([]byte, unix.CmsgSpace(8*4))
	n, oobn, flags, _, err := conn.ReadMsgUnix(buf[:], oob)
	if err != nil {
		return nil, nil, Metadata{}, fmt.Errorf("recvmsg: %w", err)
	}
	var files []*os.File
	defer func() {
		if err != nil {
			closeAll(files)
		}
	}()
	msgs, err := unix.ParseSocketControlMessage(oob[:oobn])
	if err != nil {
		return nil, nil, Metadata{}, err
	}
	for _, msg := range msgs {
		if msg.Header.Level != unix.SOL_SOCKET || msg.Header.Type != unix.SCM_RIGHTS {
			continue
		}
		rights, e := unix.ParseUnixRights(&msg)
		if e != nil {
			return nil, nil, Metadata{}, e
		}
		for _, fd := range rights {
			files = append(files, os.NewFile(uintptr(fd), "tapfd"))
		}
	}
	if flags&(unix.MSG_TRUNC|unix.MSG_CTRUNC) != 0 || n > vsw.MaxPayloadSize {
		return nil, nil, Metadata{}, errors.New("recvmsg: truncated TAPFD message")
	}
	if n == 0 {
		return nil, nil, Metadata{}, errors.New("recvmsg: empty payload (sender must include metadata)")
	}
	if len(files) == 0 {
		if code, msg, ok, e := vsw.ParseErrorResponse(buf[:n]); ok {
			if e != nil {
				return nil, nil, Metadata{}, e
			}
			if msg != "" {
				code += ": " + msg
			}
			return nil, nil, Metadata{}, fmt.Errorf("tapfd provider error %s", code)
		}
		return nil, nil, Metadata{}, errors.New("no SCM_RIGHTS fds in message")
	}
	pm, err := parseHandoff(buf[:n], ethernet)
	if err != nil {
		return nil, nil, Metadata{}, err
	}
	queues := len(files) - int(pm.NetnsFDCount)
	if pm.NetnsFDCount > 1 || queues < 1 || (pm.FDCount != 0 && int(pm.FDCount) != queues) {
		return nil, nil, Metadata{}, fmt.Errorf("fd count mismatch: fd=%d netns_fd=%d delivered=%d", pm.FDCount, pm.NetnsFDCount, len(files))
	}
	if ethernet {
		if pm.FDCount != 1 || pm.NetnsFDCount != 0 {
			return nil, nil, Metadata{}, errors.New("tapfd: ethernet requires one queue and no netns")
		}
		if err := checkEthernet(files[0]); err != nil {
			return nil, nil, Metadata{}, err
		}
	}
	if pm.NetnsFDCount == 1 {
		ns = files[queues]
	}
	return files[:queues:queues], ns, Metadata{MAC: pm.MAC, IP: pm.InnerIP}, nil
}
