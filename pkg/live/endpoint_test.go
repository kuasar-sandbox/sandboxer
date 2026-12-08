package live

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestEndpointNamesAndCanonicalGroups(t *testing.T) {
	for raw, want := range map[string]string{"tcp:EXAMPLE.COM.:0090": "tcp:example.com.:90", "A=tcp:[::0001]:90": "tcp:[::1]:90", "fd:03": "fd:3", "uds:/a/b=sock": "uds:/a/b=sock"} {
		input, err := ParseInput(raw)
		if err != nil || input.Endpoint.String() != want {
			t.Fatalf("%s: %+v %v", raw, input, err)
		}
	}
	for _, raw := range []string{"=fd:3", "9bad=fd:3", "A=fd:-1", "A=fd:3junk", "uds:relative", "uds:/a/../b", "uds:/a/./b", "uds:/a//b", "uds:/a/", "tcp:host:0", "tcp:主机:80", "tcp:host:abc", "tcp:host:65536", "tcp:::1:90", "tcp::90", "A=tls:host:90"} {
		if _, err := ParseInput(raw); err == nil {
			t.Fatalf("accepted %q", raw)
		}
	}
	dir := t.TempDir()
	actual := filepath.Join(dir, "actual")
	alias := filepath.Join(dir, "alias")
	if err := os.Mkdir(actual, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(actual, alias); err != nil {
		t.Fatal(err)
	}
	a, _ := ParseEndpoint("uds:" + filepath.Join(actual, "live.sock"))
	b, _ := ParseEndpoint("uds:" + filepath.Join(alias, "live.sock"))
	x, err := a.GroupKey()
	if err != nil {
		t.Fatal(err)
	}
	y, err := b.GroupKey()
	if err != nil || x == y {
		t.Fatalf("symbolic link merged independent groups %s %s %v", x, y, err)
	}
}

func socketPair(t *testing.T) (*os.File, *os.File) {
	t.Helper()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	a, b := os.NewFile(uintptr(fds[0]), "live-a"), os.NewFile(uintptr(fds[1]), "live-b")
	t.Cleanup(func() { a.Close(); b.Close() })
	return a, b
}

func TestFDReservationsRejectDupBeforeBytesAndPreserveOriginals(t *testing.T) {
	a, peer := socketPair(t)
	fd, err := unix.FcntlInt(a.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	dup := os.NewFile(uintptr(fd), "duplicate")
	defer dup.Close()
	if _, err := AcquireFDs([]*os.File{a, dup}); err == nil {
		t.Fatal("accepted duplicate kernel socket")
	}
	var b [1]byte
	if n, _, err := unix.Recvfrom(int(peer.Fd()), b[:], unix.MSG_DONTWAIT); n > 0 || err != unix.EAGAIN {
		t.Fatalf("validation wrote protocol bytes: %d %v", n, err)
	}
	owned, err := AcquireFDs([]*os.File{a})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := AcquireFDs([]*os.File{dup}); err == nil {
		t.Fatal("second protocol owner accepted")
	}
	if err := owned[0].Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Write([]byte{0x37}); err != nil {
		t.Fatalf("original was closed: %v", err)
	}
	if _, err := peer.Read(b[:]); err != nil || b[0] != 0x37 {
		t.Fatalf("original pair: %x %v", b, err)
	}
	owned, err = AcquireFDs([]*os.File{dup})
	if err != nil {
		t.Fatalf("claim not released: %v", err)
	}
	owned[0].Close()
}

func TestIndependentSocketsAndInvalidFDs(t *testing.T) {
	a, _ := socketPair(t)
	b, _ := socketPair(t)
	owned, err := AcquireFDs([]*os.File{a, b})
	if err != nil || len(owned) != 2 {
		t.Fatalf("independent sockets: %v", err)
	}
	for _, c := range owned {
		c.Close()
	}
	file, err := os.CreateTemp(t.TempDir(), "not-socket")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err := AcquireFDs([]*os.File{a, file}); err == nil {
		t.Fatal("accepted file as socket")
	}
	owned, err = AcquireFDs([]*os.File{a})
	if err != nil {
		t.Fatalf("failed batch left a reservation: %v", err)
	}
	owned[0].Close()
}
