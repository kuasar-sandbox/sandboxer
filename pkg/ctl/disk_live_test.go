package ctl

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"golang.org/x/sys/unix"
)

func liveBindTestServer(t *testing.T, handler func(context.Context, BindDiskRequest, []*os.File) error) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "bind-")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{Path: filepath.Join(dir, "ctl"), DiskBindLiveHandler: handler}
	if err := s.Listen(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		s.Stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
		os.Remove(dir)
	})
	return s.Path
}

func liveBindSocket(t *testing.T) *os.File {
	t.Helper()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	left, right := os.NewFile(uintptr(fds[0]), "left"), os.NewFile(uintptr(fds[1]), "right")
	t.Cleanup(func() { left.Close(); right.Close() })
	return left
}

func liveBindRequest() BindDiskRequest {
	size := int64(1 << 20)
	return BindDiskRequest{SlotName: "data", Disk: config.DiskV1{Kind: "disk", Version: 1, Size: &size}, AttemptID: NewBindAttemptID()}
}

func TestLiveBindTransfersAndBorrowsOriginalDescriptors(t *testing.T) {
	for _, count := range []int{0, 2} {
		t.Run(string(rune('0'+count)), func(t *testing.T) {
			req := liveBindRequest()
			files := make([]*os.File, count)
			for i := range files {
				index := uint32(i)
				files[i] = liveBindSocket(t)
				req.LiveFrom = append(req.LiveFrom, LiveBindSource{Source: string(rune('A' + i)), FDIndex: &index})
			}
			if count == 0 {
				req.LiveFrom = []LiveBindSource{{Endpoint: "tcp:localhost:19090"}}
			}
			called := make(chan struct{}, 1)
			path := liveBindTestServer(t, func(ctx context.Context, got BindDiskRequest, received []*os.File) error {
				if got.AttemptID != req.AttemptID || len(received) != count {
					t.Errorf("wrong transfer: %+v, %d", got, len(received))
				}
				for _, f := range received {
					flags, err := unix.FcntlInt(f.Fd(), unix.F_GETFD, 0)
					if err != nil || flags&unix.FD_CLOEXEC == 0 {
						t.Errorf("CLOEXEC missing: %v", err)
					}
				}
				called <- struct{}{}
				return nil
			})
			if err := BindDiskWithFiles(t.Context(), path, req, files); err != nil {
				t.Fatal(err)
			}
			<-called
			for _, f := range files {
				if _, err := f.Stat(); err != nil {
					t.Fatalf("borrowed original closed: %v", err)
				}
			}
		})
	}
}

func TestLiveBindReceivesDescriptorsBeforeRejectingJSON(t *testing.T) {
	path := liveBindTestServer(t, func(context.Context, BindDiskRequest, []*os.File) error {
		t.Error("invalid request reached handler")
		return nil
	})
	for _, body := range []string{`{"unknown":1}`, `{"slot_name":"d","disk":{},"live_from":[{"source":"","fd_index":0}]}`} {
		conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: path, Net: "unix"})
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
			t.Fatal(err)
		}
		file := liveBindSocket(t)
		originalPath := filepath.Join("/proc/self/fd", strconv.Itoa(int(file.Fd())))
		socket, err := os.Readlink(originalPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := WriteMessage(conn, Request{Type: TypeDiskBindLive, BodyBytes: len(body), FDCount: 1}); err != nil {
			t.Fatal(err)
		}
		if _, err := diskResponse(conn, TypeDiskBindLiveReady); err != nil {
			t.Fatal(err)
		}
		// Split the JSON so the server cannot accidentally rely on packet boundaries.
		for _, b := range []byte(body) {
			if _, err := conn.Write([]byte{b}); err != nil {
				t.Fatal(err)
			}
		}
		if _, _, err := conn.WriteMsgUnix([]byte{0x4c}, unix.UnixRights(int(file.Fd())), nil); err != nil {
			t.Fatal(err)
		}
		if _, err := diskResponse(conn, TypeDiskBindDone); !errors.Is(err, ErrDiskInvalid) {
			t.Fatal(err)
		}
		// The error reply follows received-file cleanup, but the control
		// connection can still be awaiting its deferred Close. Count references
		// to the transferred socket, independently of that transport lifetime.
		if got, err := os.Readlink(originalPath); err != nil || got != socket {
			t.Fatalf("borrowed original changed: got=%q want=%q error=%v", got, socket, err)
		}
		descriptors, err := os.ReadDir("/proc/self/fd")
		if err != nil {
			t.Fatal(err)
		}
		references := 0
		for _, descriptor := range descriptors {
			target, err := os.Readlink(filepath.Join("/proc/self/fd", descriptor.Name()))
			if errors.Is(err, os.ErrNotExist) {
				continue // The directory reader or another connection has closed.
			}
			if err != nil {
				t.Fatal(err)
			}
			if target == socket {
				references++
			}
		}
		if references != 1 {
			t.Fatalf("rejected transfer retained %d socket references; want only the borrowed original", references)
		}
		var trailing [1]byte
		if n, err := conn.Read(trailing[:]); n != 0 || err != io.EOF {
			t.Fatalf("rejected control connection did not close: bytes=%d error=%v", n, err)
		}
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestLiveBindValidationRejectsIndicesAndDuplicateSockets(t *testing.T) {
	zero, one := uint32(0), uint32(1)
	for _, inputs := range [][]LiveBindSource{
		{{FDIndex: &one}}, {{FDIndex: &zero}, {Source: "T", FDIndex: &zero}},
		{{Endpoint: "fd:3"}}, {{FDIndex: &zero, Endpoint: "tcp:localhost:1"}},
	} {
		r := liveBindRequest()
		r.LiveFrom = inputs
		if err := r.ValidateLive(1); err == nil {
			t.Fatalf("accepted %+v", inputs)
		}
	}
	path := liveBindTestServer(t, func(context.Context, BindDiskRequest, []*os.File) error {
		t.Error("duplicate socket reached handler")
		return nil
	})
	r := liveBindRequest()
	r.LiveFrom = []LiveBindSource{{FDIndex: &zero}, {Source: "T", FDIndex: &one}}
	f := liveBindSocket(t)
	if err := BindDiskWithFiles(t.Context(), path, r, []*os.File{f, f}); !errors.Is(err, ErrDiskInvalid) {
		t.Fatal(err)
	}
}

func TestLiveBindUnsupportedPeerReceivesOnlyHeader(t *testing.T) {
	dir, err := os.MkdirTemp("", "old-bind-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(dir, "ctl"), Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	l.SetDeadline(time.Now().Add(3 * time.Second))
	done := make(chan error, 1)
	go func() {
		c, err := l.AcceptUnix()
		if err != nil {
			done <- err
			return
		}
		defer c.Close()
		var req Request
		if err = ReadMessage(c, &req); err != nil {
			done <- err
			return
		}
		if req.Type != TypeDiskBindLive {
			done <- errors.New("wrong message type")
			return
		}
		WriteMessage(c, Response{Type: TypeError, Msg: "unknown type"})
		c.SetReadDeadline(time.Now().Add(time.Second))
		var b [1]byte
		n, err := c.Read(b[:])
		if n != 0 || err != io.EOF {
			done <- errors.New("client sent body after unsupported response")
			return
		}
		done <- nil
	}()
	r := liveBindRequest()
	i := uint32(0)
	r.LiveFrom = []LiveBindSource{{FDIndex: &i}}
	if err := BindDiskWithFiles(t.Context(), l.Addr().String(), r, []*os.File{liveBindSocket(t)}); err == nil {
		t.Fatal("unsupported accepted")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestLiveBindStrictSourceFields(t *testing.T) {
	for _, input := range []string{`{"source":"","endpoint":"tcp:host:1"}`, `{"fd_index":null}`, `{"fd_index":0,"extra":1}`, `null`, `{"fd_index":0,"endpoint":""}`, `{"fd_index":0,"endpoint":null}`, `{"endpoint":"tcp:host:1","endpoint":"tcp:host:2"}`} {
		var source LiveBindSource
		if json.Unmarshal([]byte(input), &source) == nil {
			t.Fatal(input)
		}
	}
}

func TestLiveBindRejectsMalformedAncillaryWithoutLeakingFDs(t *testing.T) {
	for _, tc := range []struct {
		name        string
		count, sent int
		marker      byte
	}{
		{"count", 2, 1, 0x4c}, {"marker", 1, 1, 0x00}, {"truncated", 1, MaxBindFiles + 8, 0x4c},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
			if err != nil {
				t.Fatal(err)
			}
			var conns []*net.UnixConn
			for _, fd := range fds {
				file := os.NewFile(uintptr(fd), "ancillary")
				conn, err := net.FileConn(file)
				file.Close()
				if err != nil {
					t.Fatal(err)
				}
				conns = append(conns, conn.(*net.UnixConn))
			}
			defer conns[0].Close()
			defer conns[1].Close()
			file := liveBindSocket(t)
			rights := make([]int, tc.sent)
			for i := range rights {
				rights[i] = int(file.Fd())
			}
			before, err := os.ReadDir("/proc/self/fd")
			if err != nil {
				t.Fatal(err)
			}
			for range 16 {
				if _, _, err := conns[0].WriteMsgUnix([]byte{tc.marker}, unix.UnixRights(rights...), nil); err != nil {
					t.Fatal(err)
				}
				if got, err := receiveBindFiles(conns[1], tc.count); !errors.Is(err, ErrDiskInvalid) {
					for _, f := range got {
						f.Close()
					}
					t.Fatalf("invalid transfer: %v", err)
				}
			}
			after, err := os.ReadDir("/proc/self/fd")
			if err != nil {
				t.Fatal(err)
			}
			if len(after) != len(before) {
				t.Fatalf("FD count changed: before=%d after=%d", len(before), len(after))
			}
		})
	}
}

func TestLiveReconcileRetainsIntentWithoutDescriptors(t *testing.T) {
	req := liveBindRequest()
	index := uint32(0)
	req.LiveFrom = []LiveBindSource{{Source: "disk", FDIndex: &index}}
	path := liveBindTestServer(t, func(_ context.Context, got BindDiskRequest, files []*os.File) error {
		if len(files) != 0 || !got.ReconcileOnly || got.AttemptID != req.AttemptID || len(got.LiveFrom) != 1 || got.LiveFrom[0].FDIndex == nil {
			t.Error("invalid query")
		}
		return ErrDiskNotFound
	})
	if err := ReconcileLiveDisk(context.Background(), path, req); !errors.Is(err, ErrDiskInvalid) {
		t.Fatal(err)
	}
	req.ExpectedRunID = "run"
	if err := ReconcileLiveDisk(context.Background(), path, req); !errors.Is(err, ErrDiskNotFound) {
		t.Fatal(err)
	}
	req.ReconcileOnly = true
	if err := req.ValidateLive(1); !errors.Is(err, ErrDiskInvalid) {
		t.Fatal(err)
	}
}
