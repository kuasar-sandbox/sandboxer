package ctl

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/internal/wireio"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"golang.org/x/sys/unix"
)

const (
	TypeDiskBindLive      = "disk_bind_live_v1"
	TypeDiskBindLiveReady = "disk_bind_live_ready"
	MaxBindFiles          = 64
)

// LiveBindSource is routing for this operation. FDIndex addresses the separately
// transferred array; numeric process descriptors never enter JSON or records.
type LiveBindSource struct {
	Source    string  `json:"source,omitempty"`
	BindingID string  `json:"binding_id,omitempty"`
	Endpoint  string  `json:"endpoint,omitempty"`
	FDIndex   *uint32 `json:"fd_index,omitempty"`
}

func (s *LiveBindSource) UnmarshalJSON(data []byte) error {
	type plain LiveBindSource
	var value plain
	if err := decodeLiveBindJSON(data, &value); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	if fields == nil {
		return errors.New("null Live source")
	}
	_, endpoint := fields["endpoint"]
	_, fd := fields["fd_index"]
	if endpoint == fd || (endpoint && value.Endpoint == "") {
		return errors.New("Live source requires exactly one nonempty endpoint or fd_index")
	}
	if _, exists := fields["source"]; exists && !manifest.ValidLiveSourceName(value.Source) {
		return errors.New("explicit Live source must be a nonempty valid name")
	}
	if raw, exists := fields["fd_index"]; exists && bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return errors.New("null Live fd_index")
	}
	*s = LiveBindSource(value)
	return nil
}

func decodeLiveBindJSON(data []byte, into any) error {
	if !utf8.Valid(data) {
		return errors.New("Live bind JSON is not UTF-8")
	}
	d := json.NewDecoder(bytes.NewReader(data))
	var unique func() error
	unique = func() error {
		token, err := d.Token()
		if err != nil {
			return err
		}
		switch token {
		case json.Delim('{'):
			seen := map[string]bool{}
			for d.More() {
				token, err := d.Token()
				if err != nil {
					return err
				}
				name, ok := token.(string)
				if !ok || seen[name] {
					return errors.New("duplicate Live bind JSON key")
				}
				seen[name] = true
				if err := unique(); err != nil {
					return err
				}
			}
			_, err = d.Token()
		case json.Delim('['):
			for d.More() {
				if err := unique(); err != nil {
					return err
				}
			}
			_, err = d.Token()
		}
		return err
	}
	if err := unique(); err != nil {
		return err
	}
	d = json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(into); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return errors.New("trailing Live bind JSON")
	}
	return nil
}

func NewBindAttemptID() string {
	var value [16]byte
	rand.Read(value[:])
	return hex.EncodeToString(value[:])
}

func (r BindDiskRequest) IsLive() bool {
	if r.ReconcileOnly || len(r.LiveFrom) != 0 || r.AttemptID != "" || r.ExpectedRunID != "" {
		return true
	}
	for _, raw := range append([]string{r.Disk.Base}, r.Disk.BaseFromRefs...) {
		if strings.HasPrefix(raw, "live://") {
			return true
		}
	}
	return false
}

// ValidateLive validates the complete bounded transfer before any connection
// is adopted. Each index appears exactly once; endpoint aliases remain legal.
func (r BindDiskRequest) ValidateLive(fileCount int) error {
	if r.ReconcileOnly {
		if r.ExpectedRunID == "" || fileCount != 0 {
			return fmt.Errorf("%w: reconcile needs a run and no descriptors", ErrDiskInvalid)
		}
		// Preserve the original intent, including the FD indexes. None of
		// those descriptors are transferred or consumed on this request.
		for _, source := range r.LiveFrom {
			if source.FDIndex != nil {
				fileCount++
			}
		}
	}
	if fileCount < 0 || fileCount > MaxBindFiles {
		return fmt.Errorf("%w: invalid FD count", ErrDiskInvalid)
	}
	id, err := hex.DecodeString(r.AttemptID)
	if err != nil || len(id) != 16 || hex.EncodeToString(id) != r.AttemptID {
		return fmt.Errorf("%w: attempt_id must be 32 lowercase hex characters", ErrDiskInvalid)
	}
	names, indices := map[string]bool{}, map[uint32]bool{}
	for _, item := range r.LiveFrom {
		if names[item.Source] || (item.Source != "" && !manifest.ValidLiveSourceName(item.Source)) {
			return fmt.Errorf("%w: invalid or duplicate Live source", ErrDiskInvalid)
		}
		names[item.Source] = true
		if (item.FDIndex != nil) == (item.Endpoint != "") {
			return fmt.Errorf("%w: Live source requires exactly one endpoint or fd_index", ErrDiskInvalid)
		}
		if item.FDIndex != nil {
			i := *item.FDIndex
			if uint64(i) >= uint64(fileCount) || indices[i] {
				return fmt.Errorf("%w: invalid or repeated fd_index", ErrDiskInvalid)
			}
			indices[i] = true
		} else {
			e, err := live.ParseEndpoint(item.Endpoint)
			if err != nil || e.Network == "fd" {
				return fmt.Errorf("%w: endpoint requires UDS or TCP", ErrDiskInvalid)
			}
		}
	}
	if len(indices) != fileCount {
		return fmt.Errorf("%w: unused received FD", ErrDiskInvalid)
	}
	_, err = r.MarshalBounded()
	return err
}

// ReconcileLiveDisk checks one exact intent without supplying an upstream.
// ErrDiskPending means it is still in progress. ErrDiskNotFound fences a
// never-committed attempt so even a delayed original can no longer commit.
func ReconcileLiveDisk(ctx context.Context, path string, req BindDiskRequest) error {
	req.ReconcileOnly = true
	if err := req.ValidateLive(0); err != nil {
		return err
	}
	return BindDiskWithFiles(ctx, path, req, nil)
}

// BindDiskWithFiles borrows originals. The receiver owns its SCM_RIGHTS copies.
// No body or descriptor is sent until the versioned Ready has been received.
func BindDiskWithFiles(ctx context.Context, path string, req BindDiskRequest, files []*os.File) error {
	if !req.IsLive() && len(files) == 0 {
		return BindDisk(ctx, path, req)
	}
	if req.AttemptID == "" && !req.ReconcileOnly {
		req.AttemptID = NewBindAttemptID()
	}
	if err := req.ValidateLive(len(files)); err != nil {
		return err
	}
	for _, file := range files {
		if file == nil {
			return fmt.Errorf("%w: nil FD", ErrDiskInvalid)
		}
	}
	data, err := req.MarshalBounded()
	if err != nil {
		return err
	}
	conn, closeConn, err := dialContext(ctx, path)
	if err != nil {
		return err
	}
	defer closeConn()
	if err := WriteMessage(conn, Request{Type: TypeDiskBindLive, BodyBytes: len(data), FDCount: len(files)}); err != nil {
		return err
	}
	if _, err = diskResponse(conn, TypeDiskBindLiveReady); err != nil {
		return err
	}
	if err = wireio.WriteAll(conn, data); err != nil {
		return err
	}
	if len(files) != 0 {
		fds := make([]int, len(files))
		for i, file := range files {
			fds[i] = int(file.Fd())
		}
		uds := conn.(*contextConn).Conn.(*net.UnixConn)
		n, oobn, err := uds.WriteMsgUnix([]byte{0x4c}, unix.UnixRights(fds...), nil)
		if err != nil {
			return contextTransportError(ctx, err)
		}
		if n != 1 || oobn != len(unix.UnixRights(fds...)) {
			return io.ErrShortWrite
		}
	}
	_, err = diskResponse(conn, TypeDiskBindDone)
	return err
}

func receiveBindFiles(conn *net.UnixConn, count int) (_ []*os.File, retErr error) {
	if count == 0 {
		return nil, nil
	}
	var marker [1]byte
	oob := make([]byte, unix.CmsgSpace(MaxBindFiles*4))
	raw, err := conn.SyscallConn()
	if err != nil {
		return nil, err
	}
	var n, oobn, flags int
	var receiveErr error
	err = raw.Read(func(fd uintptr) bool {
		n, oobn, flags, _, receiveErr = unix.Recvmsg(int(fd), marker[:], oob, unix.MSG_CMSG_CLOEXEC)
		return receiveErr != unix.EAGAIN && receiveErr != unix.EWOULDBLOCK && receiveErr != unix.EINTR
	})
	if err != nil {
		return nil, err
	}
	if receiveErr != nil {
		return nil, receiveErr
	}
	var files []*os.File
	defer func() {
		if retErr != nil {
			for _, file := range files {
				file.Close()
			}
		}
	}()
	msgs, err := unix.ParseSocketControlMessage(oob[:oobn])
	if err != nil {
		return nil, err
	}
	invalid := n != 1 || marker[0] != 0x4c || flags&unix.MSG_CTRUNC != 0 || len(msgs) != 1
	for _, message := range msgs {
		if message.Header.Level != unix.SOL_SOCKET || message.Header.Type != unix.SCM_RIGHTS {
			invalid = true
			continue
		}
		fds, err := unix.ParseUnixRights(&message)
		if err != nil {
			return nil, err
		}
		for _, fd := range fds {
			files = append(files, os.NewFile(uintptr(fd), "live-bind"))
			bits, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
			if err != nil || bits&unix.FD_CLOEXEC == 0 {
				invalid = true
			}
		}
	}
	if invalid || len(files) != count {
		return nil, fmt.Errorf("%w: invalid Live FD transfer", ErrDiskInvalid)
	}
	return files, nil
}

func (s *Server) serveLiveDisk(conn *net.UnixConn, header Request) error {
	if s.DiskBindLiveHandler == nil {
		return fmt.Errorf("%w: Live bind unavailable", ErrDiskUnsupported)
	}
	if header.BodyBytes <= 0 || header.BodyBytes > config.MaxPortableConfigBytes || header.FDCount < 0 || header.FDCount > MaxBindFiles {
		return fmt.Errorf("%w: invalid Live bind header", ErrDiskInvalid)
	}
	if err := WriteMessage(conn, Response{Type: TypeDiskBindLiveReady}); err != nil {
		return err
	}
	data := make([]byte, header.BodyBytes)
	if _, err := io.ReadFull(conn, data); err != nil {
		return err
	}
	files, err := receiveBindFiles(conn, header.FDCount)
	if err != nil {
		return err
	}
	defer func() {
		for _, file := range files {
			file.Close()
		}
	}()
	var req BindDiskRequest
	if err := decodeLiveBindJSON(data, &req); err != nil {
		return fmt.Errorf("%w: %w", ErrDiskInvalid, err)
	}
	if err := req.ValidateLive(len(files)); err != nil {
		return err
	}
	if err := live.ValidateFDs(files); err != nil {
		return fmt.Errorf("%w: %w", ErrDiskInvalid, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); var b [1]byte; conn.Read(b[:]); cancel() }()
	err = s.DiskBindLiveHandler(ctx, req, files)
	conn.SetReadDeadline(time.Now())
	<-done
	conn.SetReadDeadline(time.Time{})
	if err != nil {
		return err
	}
	return WriteMessage(conn, Response{Type: TypeDiskBindDone})
}
