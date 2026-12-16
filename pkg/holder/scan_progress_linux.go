package holder

import (
	"encoding/binary"
	"os"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

// ScanProgressEnv advertises an optional, per-attempt eventfd. Older holders
// ignore it and still send their single Ready record on stdout.
const ScanProgressEnv = "KUASAR_HOLDER_SCAN_PROGRESS_FD"

// NewScanProgress allocates a nonblocking counter for one managed launch.
func NewScanProgress() (*os.File, error) {
	fd, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "holder-scan-progress"), nil
}

// DrainScanProgress consumes new logical bytes verified since the previous
// poll. A notification is advisory only and can never authorize a Split.
func DrainScanProgress(f *os.File) uint64 {
	if f == nil {
		return 0
	}
	var b [8]byte
	if n, err := unix.Read(int(f.Fd()), b[:]); err == nil && n == len(b) {
		return binary.NativeEndian.Uint64(b[:])
	}
	return 0
}

// InheritedScanReporter is used synchronously while building disk layouts.
// Coalesce small runs. There is deliberately no timer that can report activity
// while a disk read has stopped. Never stall the holder on its parent.
func InheritedScanReporter() (advance func(uint64), finish func()) {
	raw := os.Getenv(ScanProgressEnv)
	fd, err := strconv.Atoi(raw)
	if err != nil || fd < 3 {
		return nil, func() {}
	}
	path, _ := os.Readlink("/proc/self/fd/" + raw)
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	if path != "anon_inode:[eventfd]" || err != nil || flags&unix.O_NONBLOCK == 0 {
		return nil, func() {}
	}
	unix.CloseOnExec(fd)
	var pending uint64
	var next time.Time
	flush := func() {
		if pending == 0 {
			return
		}
		var b [8]byte
		binary.NativeEndian.PutUint64(b[:], pending)
		if _, err := unix.Write(fd, b[:]); err == nil {
			pending = 0
		}
	}
	advance = func(delta uint64) {
		pending += delta
		if now := time.Now(); !now.Before(next) {
			flush()
			next = now.Add(time.Second)
		}
	}
	finish = func() {
		flush()
		_ = unix.Close(fd)
	}
	return advance, finish
}
