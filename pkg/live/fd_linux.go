package live

import (
	"fmt"
	"net"
	"os"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

var socketOwners = struct {
	sync.Mutex
	claims map[uint64]*socketClaim
}{claims: map[uint64]*socketClaim{}}

type socketClaim struct{ cookie uint64 }

type ownedConn struct {
	net.Conn
	claim *socketClaim
	once  sync.Once
	err   error
}

func (c *ownedConn) Close() error {
	c.once.Do(func() {
		c.err = c.Conn.Close()
		socketOwners.Lock()
		if socketOwners.claims[c.claim.cookie] == c.claim {
			delete(socketOwners.claims, c.claim.cookie)
		}
		socketOwners.Unlock()
	})
	return c.err
}

func socketCookie(file *os.File) (uint64, error) {
	if file == nil {
		return 0, fmt.Errorf("live: nil connection descriptor")
	}
	fd := int(file.Fd())
	kind, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_TYPE)
	if err != nil || kind != unix.SOCK_STREAM {
		return 0, fmt.Errorf("live: descriptor is not a stream socket")
	}
	peer, err := unix.Getpeername(fd)
	if err != nil {
		return 0, fmt.Errorf("live: stream socket is not connected: %w", err)
	}
	switch peer.(type) {
	case *unix.SockaddrUnix, *unix.SockaddrInet4, *unix.SockaddrInet6:
	default:
		return 0, fmt.Errorf("live: unsupported socket family")
	}
	cookie, err := unix.GetsockoptUint64(fd, unix.SOL_SOCKET, unix.SO_COOKIE)
	if err != nil {
		return 0, fmt.Errorf("live: obtain socket identity: %w", err)
	}
	return cookie, nil
}

// ValidateFDs checks a redundant transfer without adopting or reading it. New
// owners must still use AcquireFDs for the atomic process-wide reservation.
func ValidateFDs(files []*os.File) error {
	seen := map[uint64]bool{}
	for _, file := range files {
		cookie, err := socketCookie(file)
		if err != nil {
			return err
		}
		if seen[cookie] {
			return fmt.Errorf("live: descriptors alias the same socket")
		}
		seen[cookie] = true
	}
	return nil
}

// AcquireFDs borrows original descriptors and returns independently owned
// connections. All descriptors and SO_COOKIE conflicts are checked as one
// batch, before any caller can send a handshake byte. Duplicate indices at a
// run input are deduplicated by its source-group builder before this boundary;
// different indices that alias the same kernel socket are always rejected.
func AcquireFDs(files []*os.File) ([]net.Conn, error) {
	claims := make([]*socketClaim, len(files))
	seen := map[uint64]bool{}
	for i, file := range files {
		cookie, err := socketCookie(file)
		if err != nil {
			return nil, err
		}
		if seen[cookie] {
			return nil, fmt.Errorf("live: descriptors alias the same socket")
		}
		seen[cookie] = true
		claims[i] = &socketClaim{cookie: cookie}
	}
	socketOwners.Lock()
	for _, claim := range claims {
		if socketOwners.claims[claim.cookie] != nil {
			socketOwners.Unlock()
			return nil, fmt.Errorf("live: socket already has a protocol owner")
		}
	}
	for _, claim := range claims {
		socketOwners.claims[claim.cookie] = claim
	}
	socketOwners.Unlock()
	var connections []net.Conn
	for i, file := range files {
		conn, err := net.FileConn(file)
		if err == nil {
			// Check the owned copy as well: an original descriptor closed and
			// reused during acquisition must not inherit another socket's claim.
			var cookie uint64
			if raw, rawErr := conn.(syscall.Conn).SyscallConn(); rawErr != nil {
				err = rawErr
			} else {
				var optionErr error
				err = raw.Control(func(fd uintptr) { cookie, optionErr = unix.GetsockoptUint64(int(fd), unix.SOL_SOCKET, unix.SO_COOKIE) })
				if err == nil {
					err = optionErr
				}
			}
			if err == nil && cookie != claims[i].cookie {
				err = fmt.Errorf("live: socket changed while acquiring its protocol owner")
			}
			if err != nil {
				_ = conn.Close()
			}
		}
		if err != nil {
			for _, c := range connections {
				_ = c.Close()
			}
			socketOwners.Lock()
			for _, claim := range claims {
				if socketOwners.claims[claim.cookie] == claim {
					delete(socketOwners.claims, claim.cookie)
				}
			}
			socketOwners.Unlock()
			return nil, err
		}
		connections = append(connections, &ownedConn{Conn: conn, claim: claims[i]})
	}
	return connections, nil
}
