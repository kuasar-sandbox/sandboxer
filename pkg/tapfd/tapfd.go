// Package tapfd is sandbox-ctl's consumer side of the tapfd handoff
// protocol (docs/tapfd.md): it execs a provider helper and receives a tap
// queue fd plus metadata over a Unix socket. CH expects virtio headers;
// the Sentry endpoint requires explicitly negotiated Ethernet frames.
//
// Connector owns the TAPFD/1 grammar. Keep the framing extension usable
// with the released parser, which ignores unknown metadata fields.
package tapfd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	vsw "github.com/kuasar-sandbox/connector/pkg/tapfd"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
)

// DefaultTimeout bounds the whole handoff (exec helper → recv fd → helper exit).
const DefaultTimeout = 5 * time.Second

// Metadata is the recognized subset of the handoff payload (https://github.com/kuasar-sandbox/connector/blob/main/docs/tapfd.md#metadata-payload) sandbox-ctl acts on. Unknown keys are ignored per the protocol's
// forward-compat rule (handled by the vswitch parser).
type Metadata struct {
	MAC string // provider-assigned MAC the VMM must mirror onto virtio-net
	IP  string // interface L3 address (may be bare, no mask)
}

// AcquireConfig selects the configured tapfd transport and returns the acquired
// tap queue fd, optional tap netns fd, and provider metadata.
func AcquireConfig(ctx context.Context, cfg *config.TapFDConfig) (tap *os.File, netns *os.File, meta Metadata, err error) {
	return acquireConfig(ctx, cfg, false)
}

// AcquireEthernet obtains a single raw queue. The caller owns the returned
// file. No network namespace or other provider capability is forwarded.
func AcquireEthernet(ctx context.Context, n config.NetworkConfig) (*os.File, Metadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, Metadata{}, err
	}
	if n.TapFD == nil {
		f, err := openEthernet(n.TAP)
		return f, Metadata{}, err
	}
	f, _, m, err := acquireConfig(ctx, n.TapFD, true)
	return f, m, err
}

func acquireConfig(ctx context.Context, cfg *config.TapFDConfig, ethernet bool) (tap *os.File, netns *os.File, meta Metadata, err error) {
	if cfg == nil {
		return nil, nil, Metadata{}, errors.New("tapfd: nil config")
	}
	timeout := cfg.TimeoutDuration()
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	if cfg.Socket != "" {
		return retryBusy(ctx, timeout, func(ctx context.Context, remaining time.Duration) (*os.File, *os.File, Metadata, error) {
			return acquireSocket(ctx, cfg.Socket, cfg.Request, remaining, ethernet)
		})
	}
	argv, err := cfg.ResolvedExec()
	if err != nil {
		return nil, nil, Metadata{}, err
	}
	if len(argv) < 3 || filepath.Base(argv[0]) != "connector-ctl" || argv[1] != "vswitch" || argv[2] != "open-port" {
		return acquire(ctx, argv, timeout, ethernet)
	}
	return retryBusy(ctx, timeout, func(ctx context.Context, remaining time.Duration) (*os.File, *os.File, Metadata, error) {
		return acquire(ctx, argv, remaining, ethernet)
	})
}

// Retry only the provider's specific TUNSETIFF EBUSY. The provider continues
// to own the selected port; OPEN is not a new attach. Keep one overall
// acquisition deadline, including every attempt and wait.
func retryBusy(ctx context.Context, timeout time.Duration, acquire func(context.Context, time.Duration) (*os.File, *os.File, Metadata, error)) (*os.File, *os.File, Metadata, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	var last error
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, Metadata{}, errors.Join(last, err)
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, nil, Metadata{}, errors.Join(last, context.DeadlineExceeded)
		}
		f, ns, meta, err := acquire(ctx, remaining)
		if err == nil {
			if ctx.Err() != nil {
				closeFile(f)
				closeFile(ns)
				return nil, nil, Metadata{}, ctx.Err()
			}
			return f, ns, meta, nil
		}
		if !errors.Is(err, unix.EBUSY) {
			return f, ns, meta, err
		}
		last = err
		t := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, nil, Metadata{}, errors.Join(last, ctx.Err())
		case <-t.C:
		}
	}
}

func tapOpenBusy(message, prefix, separator, suffix string) bool {
	rest, ok := strings.CutPrefix(message, prefix)
	if !ok {
		return false
	}
	name, rest, ok := strings.Cut(rest, separator)
	return ok && name != "" && rest == name+suffix
}

func socketTapBusy(err error) bool {
	if errors.Is(err, unix.EBUSY) {
		return true
	}
	return tapOpenBusy(err.Error(), "tapfd provider error PROVIDER_INTERNAL: open_tap_", ":_ioctl_TUNSETIFF_", ":_device_or_resource_busy")
}

func helperTapBusy(stderr string) bool {
	for _, line := range strings.Split(stderr, "\n") {
		line = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), "Error: "))
		if tapOpenBusy(line, "open tap ", ": ioctl TUNSETIFF ", ": device or resource busy") {
			return true
		}
	}
	return false
}

// Acquire runs the https://github.com/kuasar-sandbox/connector/blob/main/docs/tapfd.md#dynamic-acquisition-contract-normative exec-helper handoff: it creates a connected socketpair,
// execs argv with TAPFD_SOCKET=fd=3 (the helper's inherited end) and
// TAPFD_WANT_NETNS=1 (https://github.com/kuasar-sandbox/connector/blob/main/docs/tapfd.md#requesting-a-netns-descriptor-tapfd_want_netns — request the tap's netns fd), receives exactly
// one tap fd + metadata + an optional netns fd, and requires the helper to exit
// 0. The whole exchange is bounded by timeout (<=0 → DefaultTimeout). On success
// the caller owns the returned files: tap (hand to CH via cmd.ExtraFiles) and,
// when the provider's tap is netns-isolated, netns (nil otherwise — used to
// launch CH inside the tap's network namespace, https://github.com/kuasar-sandbox/connector/blob/main/docs/tapfd.md#optional-netns-descriptor). Close both after the run.
func Acquire(ctx context.Context, argv []string, timeout time.Duration) (tap *os.File, netns *os.File, meta Metadata, err error) {
	return acquire(ctx, argv, timeout, false)
}

func helperEnv(ethernet bool) []string {
	env := []string{"TAPFD_SOCKET=fd=3"}
	for _, v := range os.Environ() {
		key, _, _ := strings.Cut(v, "=")
		switch key {
		case "TAPFD_SOCKET", "TAPFD_WANT_NETNS", "TAPFD_FRAMING":
		default:
			env = append(env, v)
		}
	}
	if ethernet {
		return append(env, "TAPFD_FRAMING=ethernet")
	}
	return append(env, "TAPFD_WANT_NETNS=1")
}

func acquire(ctx context.Context, argv []string, timeout time.Duration, ethernet bool) (tap *os.File, netns *os.File, meta Metadata, err error) {
	if len(argv) == 0 {
		return nil, nil, Metadata{}, errors.New("tapfd: empty exec argv")
	}
	if timeout <= 0 {
		timeout = DefaultTimeout
	}

	sp, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, nil, Metadata{}, fmt.Errorf("tapfd: socketpair: %w", err)
	}
	recvFile := os.NewFile(uintptr(sp[0]), "tapfd-recv")
	helperFile := os.NewFile(uintptr(sp[1]), "tapfd-helper")

	// net.FileConn dups recvFile into its own fd, so close our copy after.
	conn, err := net.FileConn(recvFile)
	_ = recvFile.Close()
	if err != nil {
		_ = helperFile.Close()
		return nil, nil, Metadata{}, fmt.Errorf("tapfd: fileconn: %w", err)
	}
	uconn, ok := conn.(*net.UnixConn)
	if !ok {
		_ = conn.Close()
		_ = helperFile.Close()
		return nil, nil, Metadata{}, fmt.Errorf("tapfd: socketpair returned %T, want *net.UnixConn", conn)
	}
	defer uconn.Close()

	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(cctx, argv[0], argv[1:]...)
	// helperFile becomes the child's fd 3 (cmd.ExtraFiles[0]); the helper dials
	// it because we point TAPFD_SOCKET at it (https://github.com/kuasar-sandbox/connector/blob/main/docs/tapfd.md#advertising-the-socket-tapfd_socket).
	// TAPFD_WANT_NETNS=1 requests the tap's netns fd (https://github.com/kuasar-sandbox/connector/blob/main/docs/tapfd.md#requesting-a-netns-descriptor-tapfd_want_netns) so we can launch
	// CH inside it; a provider whose tap isn't netns-isolated simply omits it.
	cmd.Env = helperEnv(ethernet)
	// A failed helper can leave stderr open in a child. Bound pipe draining
	// after the process exits or the handoff deadline expires.
	cmd.WaitDelay = 200 * time.Millisecond
	cmd.ExtraFiles = []*os.File{helperFile}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		_ = helperFile.Close()
		return nil, nil, Metadata{}, fmt.Errorf("tapfd: exec %s: %w", argv[0], err)
	}
	_ = helperFile.Close() // the child holds its own copy now

	deadline, _ := cctx.Deadline()
	_ = uconn.SetDeadline(deadline)
	stopCancel := context.AfterFunc(cctx, func() { _ = uconn.SetDeadline(time.Now()) })
	defer stopCancel()
	tapFiles, netnsFile, meta, rerr := recvFd(uconn, ethernet)
	werr := cmd.Wait() // helper sends one message then exits (https://github.com/kuasar-sandbox/connector/blob/main/docs/tapfd.md#helper-responsibilities-provider-side)

	if rerr != nil {
		closeAll(tapFiles)
		closeFile(netnsFile)
		err := fmt.Errorf("tapfd: recv from helper %s: %w (helper exit: %v, stderr=%q)",
			argv[0], rerr, werr, strings.TrimSpace(stderr.String()))
		// A successful handoff followed by a failing helper is never retried.
		// Only an explicit failed open, without any delivered tap fd, is safe.
		if werr != nil && (errors.Is(rerr, io.EOF) || rerr.Error() == "recvmsg: empty payload (sender must include metadata)") && helperTapBusy(stderr.String()) {
			err = errors.Join(err, unix.EBUSY)
		}
		return nil, nil, Metadata{}, err
	}
	if werr != nil { // https://github.com/kuasar-sandbox/connector/blob/main/docs/tapfd.md#runtime-responsibilities-consumer-side: non-zero exit or timeout ⇒ failure, do not use the nic
		closeAll(tapFiles)
		closeFile(netnsFile)
		return nil, nil, Metadata{}, fmt.Errorf("tapfd: helper %s exited non-zero: %w (stderr=%q)",
			argv[0], werr, strings.TrimSpace(stderr.String()))
	}
	if len(tapFiles) != 1 { // single-queue v1
		closeAll(tapFiles)
		closeFile(netnsFile)
		return nil, nil, Metadata{}, fmt.Errorf("tapfd: expected 1 tap fd, received %d", len(tapFiles))
	}
	return tapFiles[0], netnsFile, meta, nil
}

// AcquireSocket runs the persistent-provider handoff: it dials socketPath,
// sends a TAPFD/1 OPEN request built from requestFields, receives exactly one
// tap fd + metadata + an optional netns fd, and returns without spawning a
// helper process. The provider request always includes want_netns=1.
func AcquireSocket(ctx context.Context, socketPath, requestFields string, timeout time.Duration) (tap *os.File, netns *os.File, meta Metadata, err error) {
	return acquireSocket(ctx, socketPath, requestFields, timeout, false)
}

func openRequest(fields string, ethernet bool) ([]byte, error) {
	for _, field := range strings.Fields(fields) {
		key, _, _ := strings.Cut(field, "=")
		switch strings.ToLower(key) {
		case "framing", "tapfd_framing":
			return nil, errors.New("framing is selected by the executor")
		case "want_netns", "tapfd_want_netns":
			if ethernet {
				return nil, errors.New("ethernet does not request a network namespace")
			}
		}
	}
	if ethernet {
		fields = "framing=ethernet " + fields
	}
	return vsw.BuildOpenRequest(fields, !ethernet)
}

func acquireSocket(ctx context.Context, socketPath, requestFields string, timeout time.Duration, ethernet bool) (tap *os.File, netns *os.File, meta Metadata, err error) {
	if socketPath == "" {
		return nil, nil, Metadata{}, errors.New("tapfd: empty socket path")
	}
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	req, err := openRequest(requestFields, ethernet)
	if err != nil {
		return nil, nil, Metadata{}, fmt.Errorf("tapfd: build request: %w", err)
	}

	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(cctx, "unix", socketPath)
	if err != nil {
		return nil, nil, Metadata{}, fmt.Errorf("tapfd: dial %s: %w", socketPath, err)
	}
	uconn, ok := conn.(*net.UnixConn)
	if !ok {
		_ = conn.Close()
		return nil, nil, Metadata{}, fmt.Errorf("tapfd: dial %s returned %T, want *net.UnixConn", socketPath, conn)
	}
	defer uconn.Close()

	deadline, _ := cctx.Deadline()
	_ = uconn.SetDeadline(deadline)
	stopCancel := context.AfterFunc(cctx, func() { _ = uconn.SetDeadline(time.Now()) })
	defer stopCancel()
	if _, err := uconn.Write(req); err != nil {
		return nil, nil, Metadata{}, fmt.Errorf("tapfd: write request to %s: %w", socketPath, err)
	}
	tapFiles, netnsFile, meta, rerr := recvFd(uconn, ethernet)
	if rerr != nil {
		closeAll(tapFiles)
		closeFile(netnsFile)
		if socketTapBusy(rerr) {
			rerr = errors.Join(rerr, unix.EBUSY)
		}
		return nil, nil, Metadata{}, fmt.Errorf("tapfd: recv from %s: %w", socketPath, rerr)
	}
	if len(tapFiles) != 1 {
		closeAll(tapFiles)
		closeFile(netnsFile)
		return nil, nil, Metadata{}, fmt.Errorf("tapfd: expected 1 tap fd, received %d", len(tapFiles))
	}
	return tapFiles[0], netnsFile, meta, nil
}

// RecvFd receives a virtio queue set and optional trailing netns descriptor.
// On success ownership passes to the caller.
func RecvFd(conn *net.UnixConn) ([]*os.File, *os.File, Metadata, error) {
	return recvFd(conn, false)
}

func closeAll(files []*os.File) {
	for _, f := range files {
		_ = f.Close()
	}
}

func closeFile(f *os.File) {
	if f != nil {
		_ = f.Close()
	}
}
