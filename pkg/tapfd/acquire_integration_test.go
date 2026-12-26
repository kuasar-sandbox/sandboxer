//go:build integration

package tapfd

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
	"unsafe"

	vsw "github.com/kuasar-sandbox/connector/pkg/tapfd"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"golang.org/x/sys/unix"
)

const tunDev = "/dev/net/tun"

// ifReq mirrors struct ifreq for TUNSETIFF/TUNGETIFF (name + flags, padded to 40).
type ifReq struct {
	Name  [16]byte
	Flags uint16
	_     [22]byte
}

func ioctl(fd, req, arg uintptr) error {
	if _, _, e := unix.Syscall(unix.SYS_IOCTL, fd, req, arg); e != 0 {
		return e
	}
	return nil
}

// makePersistentTap creates a persistent tap (no vnet_hdr, like a provider's
// `provision`) and releases its create-queue, leaving it attachable. Cleanup
// removes the device.
func makePersistentTap(t *testing.T, name string) {
	t.Helper()
	fd, err := unix.Open(tunDev, unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open %s: %v", tunDev, err)
	}
	var req ifReq
	copy(req.Name[:], name)
	req.Flags = unix.IFF_TAP | unix.IFF_NO_PI
	if err := ioctl(uintptr(fd), uintptr(unix.TUNSETIFF), uintptr(unsafe.Pointer(&req))); err != nil {
		unix.Close(fd)
		t.Fatalf("TUNSETIFF create %s: %v", name, err)
	}
	if err := ioctl(uintptr(fd), uintptr(unix.TUNSETPERSIST), 1); err != nil {
		unix.Close(fd)
		t.Fatalf("TUNSETPERSIST(1): %v", err)
	}
	unix.Close(fd) // release create-queue; persistent device remains

	t.Cleanup(func() {
		cfd, err := unix.Open(tunDev, unix.O_RDWR|unix.O_CLOEXEC, 0)
		if err != nil {
			return
		}
		defer unix.Close(cfd)
		var r ifReq
		copy(r.Name[:], name)
		r.Flags = unix.IFF_TAP | unix.IFF_NO_PI
		if ioctl(uintptr(cfd), uintptr(unix.TUNSETIFF), uintptr(unsafe.Pointer(&r))) == nil {
			_ = ioctl(uintptr(cfd), uintptr(unix.TUNSETPERSIST), 0)
		}
	})
}

func queueFlags(t *testing.T, f *os.File) uint16 {
	t.Helper()
	var req ifReq
	if err := ioctl(f.Fd(), uintptr(unix.TUNGETIFF), uintptr(unsafe.Pointer(&req))); err != nil {
		t.Fatalf("TUNGETIFF: %v", err)
	}
	return req.Flags
}

// TestHelperProcess is re-exec'd by TestAcquireHandoffIT as the provider described by https://github.com/kuasar-sandbox/connector/blob/main/docs/tapfd.md#helper-responsibilities-provider-side
// helper. Guarded by an env var so it is a no-op in the normal test run.
// It mirrors a real provider: read TAPFD_SOCKET, open the tap with vnet_hdr,
// and SCM_RIGHTS-send the queue fd + metadata, then exit 0.
func TestHelperProcess(t *testing.T) {
	if os.Getenv("GO_TAPFD_HELPER") != "1" {
		return
	}
	// The tap name is the arg after "--".
	var tapName string
	for i, a := range os.Args {
		if a == "--" && i+1 < len(os.Args) {
			tapName = os.Args[i+1]
		}
	}
	fail := func(format string, a ...any) {
		fmt.Fprintf(os.Stderr, format, a...)
		os.Exit(2)
	}

	spec := os.Getenv("TAPFD_SOCKET") // "fd=N"
	n, err := strconv.Atoi(strings.TrimPrefix(spec, "fd="))
	if err != nil {
		fail("helper: bad TAPFD_SOCKET %q", spec)
	}
	conn, err := net.FileConn(os.NewFile(uintptr(n), "sock"))
	if err != nil {
		fail("helper: fileconn: %v", err)
	}
	uconn := conn.(*net.UnixConn)

	tap, err := openTapVnetHdr(tapName)
	if err != nil {
		fail("helper: open tap: %v", err)
	}
	payload := []byte("port=1 mac=02:00:00:00:80:01 ip=169.254.4.1 fd=1\x00")
	if _, _, err := uconn.WriteMsgUnix(payload, unix.UnixRights(int(tap.Fd())), nil); err != nil {
		fail("helper: send fd: %v", err)
	}
	_ = tap.Close()
	os.Exit(0)
}

// openTapVnetHdr attaches a queue fd (IFF_TAP|IFF_NO_PI|IFF_VNET_HDR) to an
// existing persistent tap — what a real provider hands off.
func openTapVnetHdr(name string) (*os.File, error) {
	fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	var req ifReq
	copy(req.Name[:], name)
	req.Flags = unix.IFF_TAP | unix.IFF_NO_PI | unix.IFF_VNET_HDR
	if err := ioctl(uintptr(fd), uintptr(unix.TUNSETIFF), uintptr(unsafe.Pointer(&req))); err != nil {
		unix.Close(fd)
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

// TestAcquireHandoffIT drives the full exec-helper handoff (https://github.com/kuasar-sandbox/connector/blob/main/docs/tapfd.md#dynamic-acquisition-contract-normative) against a real
// subprocess: Acquire execs the helper, which hands over a vnet_hdr tap fd, and
// Acquire returns it with parsed metadata. Verifies the fd carries IFF_VNET_HDR.
func TestAcquireHandoffIT(t *testing.T) {
	if os.Getuid() != 0 {
		t.Skip("requires root (creates a tap device)")
	}
	const name = "tapfd-acq-it"
	makePersistentTap(t, name) // from open_integration_test.go

	t.Setenv("GO_TAPFD_HELPER", "1") // inherited by the re-exec'd helper child
	argv := []string{os.Args[0], "-test.run=TestHelperProcess", "--", name}

	f, _, meta, err := Acquire(context.Background(), argv, 5*time.Second)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	defer f.Close()

	if meta.MAC != "02:00:00:00:80:01" || meta.IP != "169.254.4.1" {
		t.Errorf("meta = %+v", meta)
	}
	if fl := queueFlags(t, f); fl&unix.IFF_VNET_HDR == 0 {
		t.Errorf("handed-off fd lacks IFF_VNET_HDR (flags %#x)", fl)
	}
}

func TestEthernetHandoffIT(t *testing.T) {
	if os.Getuid() != 0 {
		t.Skip("requires a private netns with TAP access")
	}
	const name = "tapfd-raw-it"
	makePersistentTap(t, name)
	t.Setenv("GO_TAPFD_HELPER", "1")
	legacy := &config.TapFDConfig{Exec: []string{os.Args[0], "-test.run=TestHelperProcess", "--", name}}
	if f, _, err := AcquireEthernet(t.Context(), config.NetworkConfig{TapFD: legacy}); f != nil || err == nil || !strings.Contains(err.Error(), "framing") {
		t.Fatalf("legacy provider did not fail closed: %v", err)
	}

	// Every failed transfer must release the only queue for the next owner.
	for _, mode := range []string{"wrong-header", "raw", "virtio"} {
		a, b := socketPair(t)
		flags := uint16(unix.IFF_NO_PI)
		if mode != "raw" {
			flags |= unix.IFF_VNET_HDR
		}
		q, err := vsw.OpenTap(name, flags)
		if err != nil {
			t.Fatal(err)
		}
		payload := "fd=1 framing=ethernet\x00"
		if mode == "virtio" {
			payload = "fd=1\x00"
		}
		sendMsg(t, a, payload, int(q.Fd()))
		q.Close()
		files, ns, _, err := recvFd(b, mode != "virtio")
		a.Close()
		b.Close()
		if mode == "wrong-header" {
			if err == nil || files != nil || ns != nil {
				t.Fatal("accepted virtio header despite ethernet claim")
			}
			continue
		}
		if err != nil || len(files) != 1 || ns != nil {
			t.Fatalf("%s: %v", mode, err)
		}
		got := queueFlags(t, files[0])
		files[0].Close()
		if (got&unix.IFF_VNET_HDR != 0) != (mode == "virtio") {
			t.Fatalf("%s: flags=%#x", mode, got)
		}
	}
}
