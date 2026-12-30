package sandbox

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
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/internal/gvisorblock"
	"github.com/kuasar-sandbox/sandboxer/pkg/internal/gvisorstate"
	"github.com/kuasar-sandbox/sandboxer/pkg/internal/sentrynet"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
	"github.com/kuasar-sandbox/sandboxer/pkg/resctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/util"
	"github.com/kuasar-sandbox/sandboxer/pkg/vhost"
)

// ValidateSentryLaunch rejects incompatible launch inputs before acquiring disk writers.
func ValidateSentryLaunch(c *config.SandboxConfig, forwards []ForwardSpec) error {
	if err := validateSentryDisks(c); err != nil {
		return err
	}
	if c.Boot.Cmdline != "" {
		return errors.New("gvisor does not support boot.cmdline")
	}
	for _, f := range forwards {
		// The trusted outer init's reserved endpoints must never be targets
		// of a workload forwarding request.
		if f.Network == "unix" && (strings.HasPrefix(f.Address, "@kuasar-") || strings.IndexByte(f.Address, 0) >= 0) {
			return errors.New("gvisor: reserved management endpoint")
		}
	}
	if err := sentrynet.ValidateDevice(c.Network, c.Resources.Network); err != nil {
		return err
	}
	if err := sentrynet.ValidateLaunch(c.Network, ""); err != nil {
		return err
	}
	for _, m := range c.Mounts {
		switch m.Type {
		case "", "empty", "tmpfs", "disk":
		default:
			return fmt.Errorf("gvisor: unsupported mount type %q", m.Type)
		}
	}
	return c.Resources.DiffCOW.ValidateSentryDiscard()
}

func validateSentryDisks(c *config.SandboxConfig) error {
	if len(c.Boot.Disks) > config.MaxDataDisks {
		return errors.New("gvisor: too many data disks")
	}
	root := c.Boot.Root
	if root.Single() && root.Base == "" && root.DiffTemplate == "" && root.Diff == "" {
		return errors.New("gvisor: single ext4 root requires a populated source")
	}
	for _, d := range c.Boot.Disks {
		if d.PureBlock && d.Overlay != nil {
			return errors.New("gvisor: conflicting block and overlay disk")
		}
		if d.Slot == nil {
			if d.Binding != nil {
				return errors.New("gvisor: disk binding without a slot")
			}
			continue
		}
		if d.Name == "" || d.Overlay != nil || d.Disk != nil {
			return errors.New("gvisor: expected a named single-device slot")
		}
		capacity, err := d.Slot.Capacity()
		if err != nil {
			return err
		}
		if b := d.Binding; b != nil {
			if !d.PureBlock || len(b.ID) == 0 || len(b.ID) > 128 || b.SourceID == "" || diffstore.ValidateWritableSize(b.SizeBytes) != nil || (capacity != 0 && capacity != b.SizeBytes) {
				return fmt.Errorf("gvisor: invalid slot binding for %q", d.Name)
			}
		} else if d.PureBlock || d.Base != "" || len(d.BaseFromRefs) != 0 || d.Diff != "" || d.DiffTemplate != "" {
			return fmt.Errorf("gvisor: unbound slot %q has a disk source", d.Name)
		}
	}
	return nil
}

func validateSentryRuntime(s RuntimeSpec) error {
	if runtime.GOARCH != "amd64" {
		return errors.New("gvisor requires linux/amd64")
	}
	if len(s.Disks) == 0 || len(s.Disks) > 1+config.MaxDataDisks {
		return errors.New("gvisor requires a root and a valid data disk count")
	}
	for i, d := range s.Disks {
		if (i > 0 && d.Name == "") || (d.Slot && (i == 0 || d.Overlay || d.BaseCapacity != 0)) {
			return errors.New("gvisor: expected named data disks and single-device data slots")
		}
	}
	if s.Cmdline != "" {
		return errors.New("gvisor does not support boot.cmdline")
	}
	if s.Resources.Startup != nil {
		cfg := s.config()
		capacity, err := cfg.CapacityMemoryBytes()
		if err != nil {
			return err
		}
		startup, err := cfg.StartupBytes()
		if err != nil {
			return err
		}
		if capacity != startup {
			return errors.New("gvisor requires resources.startup.memory equal to capacity or omitted")
		}
	}
	if err := sentrynet.ValidateDevice(s.config().Network, s.Resources.Network); err != nil {
		return err
	}
	if s.Resources.Control.Controller != "" || len(s.LiveFrom) != 0 || len(s.LiveFiles) != 0 || len(s.LiveRefs) != 0 {
		return errors.New("gvisor requires static resources and local sources")
	}
	return nil
}

func prepareSentryHost(cfg *config.SandboxConfig, kernel, required string) (preparedHostIdentity, error) {
	actual, err := ResolveRuntimeProjection(cfg)
	if err != nil {
		return preparedHostIdentity{}, err
	}
	match, err := config.RuntimeContentMatches(required, actual)
	if err != nil {
		return preparedHostIdentity{}, err
	}
	if !match {
		return preparedHostIdentity{}, errors.New("gvisor: boot.runtime does not match the source bundle")
	}
	return preparedHostIdentity{kernel: cfg.Boot.Kernel, bundle: cfg.Boot.Runtime, sourceCold: true, projection: config.PortableProjection{KernelRef: kernel, RuntimeRef: actual}}, nil
}

type sentryProcess struct {
	binary, build, root, id, control, dir string
	cg                                    *resctl.CgroupController
	disks                                 sentryDisks
	imageFiles                            *gvisorblock.Images
	parent                                *gvisorstate.Images
	epoch                                 uint64
	linkParent                            context.Context
	base, launch                          string
	deleteOnce                            sync.Once
	deleteErr                             error
	logf                                  func(string, ...any)
	linkMu                                sync.Mutex
	forwards                              *sentryForwards
	warmForwards                          bool
	stopLinks                             context.CancelFunc
	linksDone                             chan struct{}
}

// ProbeSentry resolves only host-managed software. No execution path comes from S.
func ProbeSentry(ctx context.Context) (string, string, error) {
	if runtime.GOARCH != "amd64" {
		return "", "", errors.New("gvisor requires linux/amd64")
	}
	bin := os.Getenv("SANDBOX_GVISOR_PATH")
	if bin == "" {
		bin = "runsc"
	}
	bin, err := util.LocateBinary(bin)
	if err != nil {
		return "", "", fmt.Errorf("gvisor requires the Kuasar runsc build (SANDBOX_GVISOR_PATH): %w", err)
	}
	bin, err = filepath.Abs(bin)
	if err != nil {
		return "", "", err
	}
	probe, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ver, err := exec.CommandContext(probe, bin, "--version").Output()
	if err != nil {
		return "", "", fmt.Errorf("probe runsc: %w", err)
	}
	version, _, _ := strings.Cut(string(ver), "\n")
	hash, ok := strings.CutPrefix(version, "runsc version kuasar-v1-")
	if _, err := hex.DecodeString(hash); !ok || len(hash) != 64 || err != nil {
		return "", "", errors.New("gvisor requires a compatible Kuasar runsc build")
	}
	return bin, hash, nil
}

func newSentryProcess(ctx context.Context, p VMParams) (*sentryProcess, error) {
	bin, hash, err := ProbeSentry(ctx)
	if err != nil {
		return nil, err
	}
	var nonce [16]byte
	rand.Read(nonce[:])
	control := hex.EncodeToString(nonce[:])
	runDir, err := filepath.Abs(p.RunDir)
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp(runDir, "gv-")
	if err != nil {
		return nil, err
	}
	s := &sentryProcess{binary: bin, build: hash, dir: dir, root: filepath.Join(dir, "s"), id: "ks" + control[:12], control: control, cg: p.Cgroup, logf: p.Logf}
	if p.SentryImages != nil {
		if p.SentryImages.Info.Build != hash {
			os.RemoveAll(dir)
			return nil, errors.New("gvisor: build changed before restore")
		}
		s.parent = p.SentryImages
		s.control = p.SentryImages.Info.ControlID
	}
	if err := s.configure(p); err != nil {
		os.RemoveAll(dir)
		return nil, err
	}
	p.Logf("gvisor: build=%s platform=systrap", hash)
	return s, nil
}

// runsc compares the runtime annotation literally across restore. Normalize
// redundant components without redirecting a binding through a symlink/..
// pair to a different file than the one checked by ResolveRuntimeProjection.
func sentryRuntimePath(uri string) (string, error) {
	bundle, ok := strings.CutPrefix(uri, "file://")
	if !ok || !filepath.IsAbs(bundle) {
		return "", errors.New("gvisor: expected a local absolute boot.runtime path")
	}
	clean := filepath.Clean(bundle)
	if clean != bundle {
		original, err := os.Stat(bundle)
		if err != nil {
			return "", err
		}
		normalized, err := os.Stat(clean)
		if err != nil {
			return "", err
		}
		if !os.SameFile(original, normalized) {
			return "", errors.New("gvisor: inconsistent runtime path after normalization")
		}
	}
	return clean, nil
}

func (s *sentryProcess) configure(p VMParams) error {
	bundle, err := sentryRuntimePath(p.SnapCfg.Boot.Runtime)
	if err != nil {
		return err
	}
	empty := filepath.Join(s.dir, "empty")
	if err := os.Mkdir(empty, 0700); err != nil {
		return err
	}
	if err := os.Mkdir(s.root, 0700); err != nil {
		return err
	}
	if len(s.socket()) >= 108 {
		return errors.New("gvisor: runtime directory too long for control socket")
	}
	caps := strings.Fields("CAP_SYS_ADMIN CAP_SYS_CHROOT CAP_SETUID CAP_SETGID CAP_DAC_OVERRIDE CAP_KILL CAP_CHOWN CAP_FOWNER CAP_SETPCAP CAP_NET_ADMIN CAP_NET_RAW CAP_MKNOD CAP_SYS_PTRACE CAP_DAC_READ_SEARCH CAP_FSETID CAP_SYS_RESOURCE")
	type object = map[string]any
	var ns []object
	for _, kind := range []string{"mount", "pid", "uts", "ipc", "network"} {
		ns = append(ns, object{"type": kind})
	}
	oci := object{
		"ociVersion":  "1.0.2",
		"root":        object{"path": empty, "readonly": true},
		"annotations": object{"dev.kuasar.sandbox.root": "v1", "dev.gvisor.spec.rootfs.type": "erofs", "dev.gvisor.spec.rootfs.source": bundle},
		"process":     object{"args": []string{"/sbin/init", "sentry", s.control}, "cwd": "/", "user": object{"uid": 0, "gid": 0}, "env": []string{"PATH=/bin:/sbin:/opt/sandbox-runtime/bin:/usr/bin"}, "capabilities": object{"bounding": caps, "effective": caps, "permitted": caps}},
		"mounts":      []object{{"type": "proc", "source": "proc", "destination": "/proc"}, {"type": "sysfs", "source": "sysfs", "destination": "/sys"}, {"type": "tmpfs", "source": "tmpfs", "destination": "/dev"}},
		"linux":       object{"namespaces": ns, "resources": object{"memory": object{"limit": p.CapBytes}}},
	}
	data, err := json.Marshal(oci)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(s.dir, "config.json"), data, 0600)
}

func (s *sentryProcess) socket() string { return filepath.Join(s.root, "runsc-"+s.id+".sock") }

func (s *sentryProcess) command(ctx context.Context, args ...string) *exec.Cmd {
	prefix := []string{"--root=" + s.root, "--platform=systrap", "--network=none", "--allow-live-tcp-migration=false", "--allow-connected-on-save=false", "--ignore-cgroups", "--in-sandbox-cgroup=v2", "--overlay2=none", "--directfs=false"}
	cmd := exec.CommandContext(ctx, s.binary, append(prefix, args...)...)
	cmd.Dir = s.dir
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return cmd
}

// attachSentryQueue is called once when starting runsc. For a cold runtime
// only the MAC is known. Restore must rebuild the entire NIC before sockets.
func attachSentryQueue(cmd *exec.Cmd, p VMParams) {
	identity := p.NetMAC
	if p.SentryImages != nil {
		identity = sentrynet.Identity(p.SnapCfg.Network, p.NetMAC)
	}
	last := len(cmd.Args) - 1
	id := cmd.Args[last]
	cmd.Args = append(cmd.Args[:last], fmt.Sprintf("--kuasar-tap-fd=%d", 3+len(cmd.ExtraFiles)), "--kuasar-net="+identity)
	if p.SentryImages != nil && p.ReconfigureSentryNetwork {
		cmd.Args = append(cmd.Args, "--kuasar-reconfigure-network")
	}
	cmd.Args = append(cmd.Args, id)
}

func (s *sentryProcess) run(ctx context.Context, files []*os.File, args ...string) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := s.command(ctx, append(args, s.id)...)
	cmd.ExtraFiles = files
	if err := s.cg.ConfigureSysProcAttr(cmd.SysProcAttr); err != nil {
		return err
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("runsc %s: %w: %.1024s", args[0], err, out)
	}
	return nil
}

func (s *sentryProcess) bind(ctx context.Context, disks []DiskBackend, cfg *config.SandboxConfig, fresh uint16, ioctl *vhost.IOController) error {
	if err := s.disks.open(ctx, disks, cfg, ioctl); err != nil {
		return err
	}
	files, args, err := s.disks.arguments(nil, fresh)
	if err != nil {
		return err
	}
	return s.run(ctx, files, args...)
}

func (s *sentryProcess) destroy() error {
	s.deleteOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		s.deleteErr = s.run(ctx, nil, "delete", "--force")
	})
	return s.deleteErr
}

func (s *sentryProcess) close() error {
	s.drainLinks()
	err := s.destroy()
	if s.imageFiles != nil {
		err = errors.Join(err, s.imageFiles.Close())
	}
	err = errors.Join(err, s.disks.close())
	if err != nil {
		return err
	}
	return os.RemoveAll(s.dir)
}

// A relay lives in the outer PID namespace. No application path or argument
// participates in constructing its command. Closing stdin cancels idle accept.
type sentryRelay struct {
	cmd *exec.Cmd
	in  io.WriteCloser
	out io.ReadCloser
}

func (s *sentryProcess) relay(ctx context.Context, side string) (*sentryRelay, error) {
	cmd := s.command(ctx, "exec", s.id, "/opt/sandbox-runtime/bin/sandbox-init", "sentry-relay", "--"+side, s.control)
	if err := s.cg.ConfigureSysProcAttr(cmd.SysProcAttr); err != nil {
		return nil, err
	}
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		in.Close()
		return nil, err
	}
	// The stdio pipes are also owned by the relay task inside Sentry.
	// Killing just the outer runsc client leaves the acceptor alive during
	// capture. Signal EOF first, then join the client before freezing.
	cmd.Cancel = func() error { _ = in.Close(); return nil }
	cmd.WaitDelay = 4 * time.Second
	if err = cmd.Start(); err != nil {
		in.Close()
		out.Close()
		return nil, err
	}
	return &sentryRelay{cmd, in, out}, nil
}

func (r *sentryRelay) bridge(conn net.Conn, first []byte) {
	defer conn.Close()
	done := make(chan struct{})
	go func() { defer close(done); _, _ = io.Copy(r.in, conn); r.in.Close() }()
	if _, err := conn.Write(first); err == nil {
		_, _ = io.Copy(conn, r.out)
	}
	conn.Close()
	<-done
}

func (s *sentryProcess) startLinks(parent context.Context, base, launch string) error {
	s.linkMu.Lock()
	defer s.linkMu.Unlock()
	s.linkParent = parent
	s.base = base
	s.launch = launch
	if s.stopLinks != nil {
		return errors.New("gvisor: management transport already active")
	}
	l, err := net.Listen("unix", base)
	if err != nil {
		return err
	}
	ctx, stop := context.WithCancel(parent)
	s.stopLinks = stop
	done := make(chan struct{})
	s.linksDone = done
	forwards := &sentryForwards{ctx: ctx, start: s.relay, gate: make(chan struct{}, 1)}
	s.forwards = forwards
	go func() {
		defer close(done)
		var group sync.WaitGroup
		defer group.Wait()
		group.Go(forwards.wait)
		if s.warmForwards {
			group.Go(func() {
				dial, cancel := context.WithTimeout(ctx, proto.DeadlineConnect)
				defer cancel()
				if _, err := forwards.get(dial); err != nil && ctx.Err() == nil {
					s.logf("gvisor: forward relay: %v", err)
				}
			})
		}
		context.AfterFunc(ctx, func() { l.Close() })
		group.Go(func() {
			for {
				c, err := l.Accept()
				if err != nil {
					return
				}
				group.Go(func() {
					defer c.Close()
					_ = c.SetDeadline(time.Now().Add(5 * time.Second))
					preface := make([]byte, len(proto.HostConnectLine))
					if _, err := io.ReadFull(c, preface); err != nil || !bytes.Equal(preface, proto.HostConnectLine) {
						return
					}
					r, err := s.relay(ctx, "guest")
					if err != nil {
						return
					}
					defer r.cmd.Wait()
					_ = c.SetDeadline(time.Time{})
					r.bridge(c, []byte("OK 5000\n"))
				})
			}
		})
		for ctx.Err() == nil {
			r, err := s.relay(ctx, "host")
			if err != nil {
				if ctx.Err() == nil {
					s.logf("gvisor: host relay: %v", err)
				}
				time.Sleep(50 * time.Millisecond)
				continue
			}
			var first [1]byte
			if _, err := io.ReadFull(r.out, first[:]); err != nil {
				r.in.Close()
				r.cmd.Wait()
				if ctx.Err() == nil {
					time.Sleep(30 * time.Millisecond)
				}
				continue
			}
			group.Go(func() {
				defer r.cmd.Wait()
				conn, err := (&net.Dialer{}).DialContext(ctx, "unix", launch)
				if err != nil {
					r.in.Close()
					r.out.Close()
					return
				}
				r.bridge(conn, first[:])
			})
		}
	}()
	return nil
}

func (s *sentryProcess) drainLinks() {
	s.linkMu.Lock()
	defer s.linkMu.Unlock()
	if s.stopLinks != nil {
		s.stopLinks()
		<-s.linksDone
		s.stopLinks = nil
		s.forwards = nil
	}
}

func (s *sentryProcess) restoreCommand(ctx context.Context) (*exec.Cmd, error) {
	i := s.parent
	files, err := gvisorblock.OpenImages(ctx, i.Checkpoint, i.Meta, i.Pages)
	if err != nil {
		return nil, err
	}
	s.imageFiles = files
	fds, args, err := s.disks.arguments(files.Dir(), 0)
	if err != nil {
		return nil, err
	}
	cmd := s.command(ctx, append(args, s.id)...)
	cmd.ExtraFiles = fds
	return cmd, nil
}

// prepareCapture runs after guest quiesce while the disk writer is still
// available. Only a settled Sentry epoch may be handed to the group writer.
func (s *sentryProcess) prepareCapture(ctx context.Context, save *checkpointMemorySave, src *snapshot.Sources, budget uint64, cpus int, capacity uint64) (*gvisorstate.Capture, error) {
	s.drainLinks()
	s.epoch++
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	pauseStart := time.Now()
	c, err := gvisorstate.Prepare(ctx, s.socket(), s.epoch)
	pausedAt := time.Now()
	if err != nil {
		return nil, err
	}
	info := gvisorstate.Info{Build: s.build, ControlID: s.control, Budget: budget, CPUs: cpus, Capacity: capacity}
	if err = c.Encode(info, s.parent); err != nil {
		return c, err
	}
	if err = s.disks.fence(ctx); err != nil {
		return c, err
	}
	save.file, err = memorycheckpoint.ReadOnlyMemfd(int(c.File.Fd()))
	if err != nil {
		return c, err
	}
	src.Prepared = &snapshot.PreparedExecution{Config: c.ConfigJSON, State: c.StateJSON, PauseStart: pauseStart, PausedAt: pausedAt}
	src.MemfdFD = int(save.file.Fd())
	src.MemfdSize = int64(c.View.Size)
	src.CaptureMemory = func(context.Context) (*memory.CaptureView, error) { return c.View, nil }
	save.sentryCapture = c
	save.sentry = s
	return c, nil
}

func (s *sentryProcess) abortCapture(c *gvisorstate.Capture) error {
	if c != nil {
		defer c.Close()
		if err := s.disks.resume(); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := c.Abort(ctx); err != nil {
			return err
		}
	}
	return s.startLinks(s.linkParent, s.base, s.launch)
}

// Wait for the restore process to publish running state before accepting the
// one-shot guest Restore exchange. An exec started against a partial state
// directory can exit before it ever connects to PID 1.
func (s *sentryProcess) waitRunning(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var last string
	for {
		cmd := s.command(ctx, "state", s.id)
		if err := s.cg.ConfigureSysProcAttr(cmd.SysProcAttr); err != nil {
			return err
		}
		out, err := cmd.CombinedOutput()
		var state struct {
			Status string `json:"status"`
		}
		if err == nil && json.Unmarshal(out, &state) == nil && state.Status == "running" {
			return nil
		}
		last = string(out)
		select {
		case <-ctx.Done():
			return fmt.Errorf("gvisor waiting for running state: %w: %.512s", ctx.Err(), last)
		case <-time.After(20 * time.Millisecond):
		}
	}
}
