package memorycheckpoint

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// LiveHolderIdentity is private owner evidence. It contains no inherited FD and
// makes no crash persistence promise. Generation and directory inode distinguish
// a restarted owner from a stale socket or a reused process number.
type LiveHolderIdentity struct {
	Generation string                  `json:"generation"`
	PID        int                     `json:"pid"`
	StartTime  uint64                  `json:"start_time"`
	Directory  HolderDirectoryIdentity `json:"directory"`
	SocketPath string                  `json:"socket_path"`
	Scope      string                  `json:"scope"`
}

type LiveHolder struct {
	id          LiveHolderIdentity
	directory   *holderDirectory
	listener    *net.UnixListener
	ctx         context.Context
	cancel      context.CancelFunc
	mu          sync.Mutex
	connections map[*net.UnixConn]bool
	wg          sync.WaitGroup
	once        sync.Once
	err         error
	socketInfo  os.FileInfo
}

// PrepareLiveHolder reuses holder directory/process protections for pending disk
// or memory artifacts without manufacturing a memfd record. Its marker is an
// ordinary write/close, deliberately independent of durable memfd record helpers.
func PrepareLiveHolder(runRoot, generation, scope string, serve func(context.Context, net.Conn) error) (*LiveHolder, error) {
	if generation == "" || scope == "" || serve == nil {
		return nil, errors.New("invalid Live holder identity")
	}
	if err := os.MkdirAll(runRoot, 0700); err != nil {
		return nil, err
	}
	path, err := os.MkdirTemp(runRoot, ".kl-")
	if err != nil {
		return nil, err
	}
	file, err := openDirectory(path)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		file.Close()
		return nil, err
	}
	id, err := fileIdentity(file)
	if err != nil {
		file.Close()
		return nil, err
	}
	directory := &holderDirectory{file: file, id: HolderDirectoryIdentity{Path: path, Device: id.Device, Inode: id.Inode}}
	start, err := ProcessStartTime(os.Getpid())
	if err != nil {
		directory.close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &LiveHolder{directory: directory, ctx: ctx, cancel: cancel, connections: map[*net.UnixConn]bool{}}
	h.id = LiveHolderIdentity{Generation: generation, PID: os.Getpid(), StartTime: start, Directory: directory.id, SocketPath: filepath.Join(path, holderSocketName), Scope: scope}
	data, err := json.Marshal(h.id)
	if err != nil {
		h.Close()
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(path, "live.json"), data, 0600); err != nil {
		h.Close()
		return nil, err
	}
	bindPath := fmt.Sprintf("/proc/self/fd/%d/%s", file.Fd(), holderSocketName)
	h.listener, err = net.ListenUnix("unix", &net.UnixAddr{Name: bindPath, Net: "unix"})
	if err != nil {
		h.Close()
		return nil, err
	}
	h.listener.SetUnlinkOnClose(false)
	if err := os.Chmod(h.id.SocketPath, 0600); err != nil {
		h.Close()
		return nil, err
	}
	h.socketInfo, err = os.Lstat(h.id.SocketPath)
	if err != nil {
		h.Close()
		return nil, err
	}
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		for {
			c, err := h.listener.AcceptUnix()
			if err != nil {
				return
			}
			h.mu.Lock()
			if h.ctx.Err() != nil {
				h.mu.Unlock()
				c.Close()
				return
			}
			h.connections[c] = true
			h.wg.Add(1)
			h.mu.Unlock()
			go func() {
				defer h.wg.Done()
				defer c.Close()
				defer func() { h.mu.Lock(); delete(h.connections, c); h.mu.Unlock() }()
				_ = DispatchHolderConnection(c, serve, nil)
			}()
		}
	}()
	return h, nil
}

func (h *LiveHolder) Identity() LiveHolderIdentity { return h.id }
func (h *LiveHolder) Close() error {
	if h == nil {
		return nil
	}
	h.once.Do(func() {
		h.cancel()
		if h.listener != nil {
			h.err = h.listener.Close()
		}
		h.mu.Lock()
		for c := range h.connections {
			c.Close()
		}
		h.mu.Unlock()
		h.wg.Wait()
		if h.directory != nil && h.directory.file != nil {
			if err := verifyDirectory(h.directory.file, h.directory.id); err != nil {
				h.err = errors.Join(h.err, err)
			} else {
				// Remove only the marker and socket created by this guarded owner.
				data, err := os.ReadFile(filepath.Join(h.directory.id.Path, "live.json"))
				var got LiveHolderIdentity
				if err == nil {
					err = json.Unmarshal(data, &got)
					if got != h.id {
						err = errors.New("Live holder marker changed")
					}
				}
				if err == nil && h.socketInfo != nil {
					current, e := os.Lstat(h.id.SocketPath)
					if e == nil && !os.SameFile(current, h.socketInfo) {
						err = errors.New("Live holder socket identity changed")
					} else if e != nil && !os.IsNotExist(e) {
						err = e
					}
				}
				if err == nil {
					for _, name := range []string{holderSocketName, "live.json"} {
						e := unix.Unlinkat(int(h.directory.file.Fd()), name, 0)
						if e != nil && !errors.Is(e, unix.ENOENT) {
							h.err = errors.Join(h.err, e)
						}
					}
					h.err = errors.Join(h.err, os.Remove(h.directory.id.Path))
				} else if os.IsNotExist(err) {
					h.err = errors.Join(h.err, os.Remove(h.directory.id.Path))
				} else {
					h.err = errors.Join(h.err, err)
				}
			}
			h.err = errors.Join(h.err, h.directory.file.Close())
			h.directory.file = nil
		}
	})
	return h.err
}

type replayHolderConn struct {
	net.Conn
	reader io.Reader
}

func (c replayHolderConn) Read(b []byte) (int, error) { return c.reader.Read(b) }

// DispatchHolderConnection reads and replays exactly four bytes. CONN and the
// existing little-endian bounded holder length are disjoint protocol prefixes.
func DispatchHolderConnection(c *net.UnixConn, liveServe func(context.Context, net.Conn) error, legacy func(io.Reader) error) error {
	if _, err := holderPeer(c); err != nil {
		return err
	}
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	var prefix [4]byte
	if _, err := io.ReadFull(c, prefix[:]); err != nil {
		return err
	}
	_ = c.SetReadDeadline(time.Time{})
	reader := io.MultiReader(bytes.NewReader(prefix[:]), c)
	if string(prefix[:]) == "CONN" {
		if liveServe == nil {
			return errors.New("holder has no retained Live artifacts")
		}
		return liveServe(context.Background(), replayHolderConn{c, reader})
	}
	if legacy == nil {
		return errors.New("holder has no frozen memfd")
	}
	return legacy(reader)
}

func holderPeer(c *net.UnixConn) (*unix.Ucred, error) {
	raw, err := c.SyscallConn()
	if err != nil {
		return nil, err
	}
	var cred *unix.Ucred
	var inner error
	if err = raw.Control(func(fd uintptr) { cred, inner = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) }); err != nil {
		return nil, err
	}
	if inner != nil {
		return nil, inner
	}
	if cred.Uid != uint32(os.Geteuid()) {
		return nil, errors.New("holder peer owner mismatch")
	}
	return cred, nil
}

func DialLiveHolder(ctx context.Context, id LiveHolderIdentity) (net.Conn, error) {
	if id.Generation == "" || id.PID <= 0 || id.StartTime == 0 || id.SocketPath != filepath.Join(id.Directory.Path, holderSocketName) {
		return nil, errors.New("invalid Live holder evidence")
	}
	start, state, err := processIdentityState(id.PID)
	if err != nil || start != id.StartTime || state == 'Z' || state == 'X' {
		return nil, errors.New("Live holder owner is not alive")
	}
	directory, err := openDirectory(id.Directory.Path)
	if err != nil {
		return nil, err
	}
	defer directory.Close()
	if err := verifyDirectory(directory, id.Directory); err != nil {
		return nil, err
	}
	marker, err := os.Open(fmt.Sprintf("/proc/self/fd/%d/live.json", directory.Fd()))
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(marker, (64<<10)+1))
	if err = errors.Join(err, marker.Close()); err != nil {
		return nil, err
	}
	var actual LiveHolderIdentity
	if len(data) > 64<<10 || json.Unmarshal(data, &actual) != nil || actual != id {
		return nil, errors.New("Live holder marker mismatch")
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", fmt.Sprintf("/proc/self/fd/%d/%s", directory.Fd(), holderSocketName))
	if err != nil {
		return nil, err
	}
	cred, err := holderPeer(conn.(*net.UnixConn))
	if err != nil || int(cred.Pid) != id.PID {
		conn.Close()
		return nil, errors.Join(errors.New("Live holder peer process mismatch"), err)
	}
	start, err = ProcessStartTime(int(cred.Pid))
	if err != nil || start != id.StartTime {
		conn.Close()
		return nil, errors.New("Live holder peer generation changed")
	}
	return conn, nil
}
