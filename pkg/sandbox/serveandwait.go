package sandbox

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	manifestbundle "github.com/kuasar-sandbox/accelerator/pkg/manifest/bundle"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/ingest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/internal/checkpointmode"
	"github.com/kuasar-sandbox/sandboxer/internal/executor"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/chapi"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/guestlink"
	"github.com/kuasar-sandbox/sandboxer/pkg/internal/gvisorstate"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/mux"
	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
	"github.com/kuasar-sandbox/sandboxer/pkg/resctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/stdio"
	"github.com/kuasar-sandbox/sandboxer/pkg/uffd"
	"github.com/kuasar-sandbox/sandboxer/pkg/usage"
	"github.com/kuasar-sandbox/sandboxer/pkg/usagereader"
	"github.com/kuasar-sandbox/sandboxer/pkg/vhost"
	"golang.org/x/sys/unix"
)

// CmdEnv carries the resolved per-sandbox socket paths + the memfd to a
// caller's BuildCmd closure. ServeAndWait owns both the path layout and
// the memfd, so the cold / restore CH cmdlines (which differ — full
// boot args vs `--restore source_url=`) are the only thing the callers
// supply, computed against paths ServeAndWait already decided.
type CmdEnv struct {
	Memfd  *memory.Memfd
	CHSock string
	// Disks are the CH --disk devices in order (root first, then data disks);
	// each carries its socket + readonly flag. BuildCmd emits one --disk per
	// entry in this order, fixing the guest /dev/vd[a,b,c…] assignment.
	Disks     []DiskArg
	VsockBase string
	UffdSock  string
	RunDir    string

	// TapFDNum is the CH-visible fd of the inherited tap queue (cmd.ExtraFiles
	// after memfd → 4), or 0 when there is no fd-handoff network (tap-name or
	// no network). NetMAC is the effective virtio-net MAC the cmd builder puts
	// in CH's --net mac= (tapfd metadata override or config). See docs/runtime.md.
	TapFDNum int
	NetMAC   string
}

// PostSpawnCtx is handed to a caller's PostSpawn closure right after CH
// is started. It exposes exactly the shared machinery the two settle
// protocols need:
//
//   - cold start: spawn a goroutine that gates pinger.Start on
//     Launch.HelloDone and local Memory.StartCold + Hooks.Settled on
//     Launch.LaunchAckDone, then return nil (fire-and-forget).
//   - restore: synchronously waitAPI → /vm.resume → guestlink.OpenMUXViaRestore →
//     EstablishMUX → guestlink.Pinger.Start → Hooks.Settled → Memory.StartRestore;
//     Ctx is cancelled by a retained shutdown signal so every synchronous
//     barrier unwinds. A non-signal error aborts and kills CH; a retained signal
//     continues into the normal graceful CH shutdown/escalation path while
//     backend services remain on their separate VM lifecycle context.
type PostSpawnCtx struct {
	Ctx          context.Context
	Cmd          *exec.Cmd
	Pinger       *guestlink.Pinger
	Launch       *guestlink.LaunchServer
	EstablishMUX func(net.Conn, proto.StdioSpec) error
	Hooks        *resctl.ControllerHooks
	Memory       *resctl.MemoryController
	CHSock       string
	Logf         func(string, ...any)
	NotifyReady  func()
}

// VMParams is the input to ServeAndWait — everything the shared
// back-half needs that differs between cold start and restore. The
// callers (sandbox.Run / restore.Run) keep their own thin front-half
// (config resolution, cgroup, controller admit) and converge here.
type VMParams struct {
	ReconfigureSentryNetwork bool // opt-in on a gVisor restore only

	SentryImages     *gvisorstate.Images
	Executor         string
	RunID            string // new Host execution identity, never restored from Guest memory
	DiskStorage      *artifact.ProcessStorage
	DiskCache        *diffstore.Cache
	DiskIO           *vhost.IOController // runtime-wide rate policy; nil means unrestricted
	DiskCurrentRun   *artifact.CurrentRun
	DiskPlan         *CheckpointDiskPlan
	HolderExecutable string // explicit executable for Holder launches after restore
	EnableCheckpoint bool
	// Deprecated: only selects automatic Live reception (including BindDisk). New checkpoints use local.
	CheckpointMode     string
	CheckpointOwner    *diffstore.DirectoryOwner // borrowed target owner, separate from source export pins
	owner              *Runtime
	Ctx                context.Context
	SandboxID          string
	BaseDir            string
	Balloon            *resctl.BalloonController
	RunDir             string // already created by the caller (caller defers RemoveAll)
	Logf               func(string, ...any)
	StdioMode          stdio.Mode
	PingFatalThreshold int
	StartUnixNs        int64         // T0 for the stats wallclock window
	StatsJSONPath      string        // if non-empty, dump the stats JSON on exit
	StatsInterval      time.Duration // if > 0, periodically log lazy-load stats (uffd + vhost); 0 = off

	CapBytes   int64               // RAM capacity (memfd size); also stats UffdRAMSize
	UffdSource uffd.SnapshotReader // ZeroSource (cold) | snapshot source (restore)

	// Disks are the logical disks served to the guest, in order: Disks[0] is
	// the root, Disks[1:] are the boot.disks[] data disks (boot.disks[] order).
	// ServeAndWait expands each into its vhost device(s) in CH --disk order
	// (single → one writable device; overlay → ro base then rw upper). The
	// guest's /dev/vd[a,b,c…] follow this order.
	Disks []DiskBackend

	LaunchSpec    *proto.LaunchSpec // cold: real spec; restore: &proto.LaunchSpec{} placeholder
	WireLaunchMUX bool              // cold: true (launch conn → MUX); restore: false (MUX via PostSpawn)
	StartTimeout  time.Duration     // host wait for launch_ack (covers guest init); 0 = indefinite
	// VAReportDeadline bounds the CH→host uffd-fd handoff handshake (shared
	// cold/restore); 0 = no forced timeout. From cfg.VAReportDeadline().
	VAReportDeadline time.Duration
	// PingTimeout bounds the host→guest ping round-trip; 0 → no forced timeout
	// (resolved to config.NoForcedTimeout, since DialRaw needs a value). cfg.PingDeadline().
	PingTimeout time.Duration
	// AppNotifyDeadline bounds the host read of one guest→host launch-port
	// message (hello / app_started / app_exited / mem_report); 0 = no forced
	// timeout. From cfg.AppNotifyDeadline().
	AppNotifyDeadline time.Duration
	Hooks             *resctl.ControllerHooks
	Memory            *resctl.MemoryController

	// CH inherits a TAPFD queue after the memfd (fd 4). Sentry inherits a
	// raw queue after any image descriptors. Close the Sentry handoff copy
	// once the launcher is ready. Callers retain fallback cleanup on spawn errors.
	// NetMAC is the effective guest MAC.
	TapFile *os.File
	NetMAC  string

	// Cgroup, when active, creates CH directly in the per-sandbox cgroup.
	// sandbox-ctl deliberately
	// stays in its parent cgroup — see pkg/sandbox/cgroup.go header for the
	// memcg-throttle deadlock that caused.
	Cgroup *resctl.CgroupController

	// NetnsFile, when non-nil, is the tap's network-namespace fd from the same
	// handoff (https://github.com/kuasar-sandbox/connector/blob/main/docs/tapfd.md#optional-netns-descriptor). ServeAndWait fork/execs CH on a thread that
	// setns()'d into it, so CH runs inside the tap's netns. CH does NOT inherit
	// this fd (it's not an ExtraFile); the caller closes it after the run.
	NetnsFile *os.File

	SnapCfg        *config.SandboxConfig // ctl.sock SnapshotHandler.Cfg
	PortableConfig *config.PortableSandboxConfig
	SourceBinding  *RunSourceBinding
	MemoryBinding  *MemorySourceBinding
	ManifestCfg    *config.ManifestConfig
	Fetcher        fetch.Fetcher
	BundleReader   *manifestbundle.Reader
	BundleFetcher  *manifestbundle.ManifestFetcher
	RefLocations   config.RefLocations
	CustomerKeyFn  ingest.CustomerKeyFunc
	LocalCodec     tarstream.Codec
	LocalRequired  bool

	// Forwards are the parsed `--connect` port-forward directives. Each
	// gets a host-local listener whose accepted connections are spliced to
	// a guest-side target via a reverse channel (docs/guest-abi.md#forward-sessions). Empty → no port forwarding.
	Forwards []ForwardSpec

	BuildCmd  func(CmdEnv) (cmd *exec.Cmd, cleanup func(), err error)
	PostSpawn func(PostSpawnCtx) error

	// NotifyReadiness is optional. ReadyOnAppStarted selects the cold-start
	// barrier; restore instead calls PostSpawnCtx.NotifyReady explicitly after
	// its restore ACK and host-side MUX establishment.
	NotifyReadiness   ReadinessNotify
	ReadyOnAppStarted bool
}

// DiskBackend is one logical disk served to the guest (root or a boot.disks[]
// data disk). Single-disk: Cow only (one writable ext4 device). Overlay:
// Reader (ro erofs base) THEN Cow (rw ext4 upper) — two devices. ServeAndWait
// expands each into its vhost device(s) in CH --disk order. DiffPath/OwnedDiff
// describe the Cow's writable diff for diagnostics and lifecycle cleanup;
// snapshot data comes from Cow.SnapshotView.
type DiskBackend struct {
	Slot      bool
	Overlay   bool
	Reader    diffstore.BlockReader // overlay only (ro base); nil in single-disk
	Cow       *diffstore.Disk       // the writable ext4 (always present)
	BasePath  string                // overlay: ro base stats path
	DiffPath  string                // the Cow's diff file (stats/diagnostics/cleanup path)
	OwnedDiff bool                  // diff is auto-created (ours) → eligible for zero-copy move on destroy-snapshot
}

// servedDevice is one expanded vhost device (a DiskBackend yields 1 or 2),
// in CH --disk order. ReadOnly marks the CH --disk readonly=on.
type servedDevice struct {
	sock     string
	readonly bool
}

// DiskArg is one CH --disk in order (socket + readonly), handed to BuildCmd so
// the cold/restore cmdlines emit the right device set without re-deriving it.
type DiskArg struct {
	Sock     string
	ReadOnly bool
}

// SnapDiskRef is one logical disk's writable diff for the snapshot path, in
// logical order (root, then data disks). SnapshotView supplies the live COW's
// upper-only logical view; Size supports predictable preflight checks without
// constructing that view, and DiffPath remains for diagnostics and cleanup.
type SnapDiskRef struct {
	WaitOwnership     func(context.Context) error
	FreezeCheckpoint  func(context.Context) (*diffstore.FrozenDisk, error)
	Slot              bool
	DiffID            string
	Checkpoint        func(context.Context, string) error
	DeleteCheckpoint  func(context.Context, string) error
	DeleteCheckpoints func(context.Context, []string) error
	ListCheckpoints   func(context.Context) ([]string, error)
	WaitMaterialized  func(context.Context) error
	Export            func(context.Context) (snapshot.ExportView, error)
	DiffPath          string
	OwnedDiff         bool
	Size              int64
	SnapshotView      func() (io.ReadSeeker, []sparse.Extent, error)
	WaitReady         func(context.Context) error
	CheckError        func() error
}

// Cold starts already have a populated RuntimeSpec. Restore reconstructs it
// for subsequent disk binds and checkpoint saves, including detached Holders.
func (s *RuntimeSpec) restoreDisks(p *VMParams, restoredShapes []RuntimeDiskSpec) {
	s.Disks = restoredShapes
	s.CurrentRun = p.DiskCurrentRun
	s.EnableCheckpoint = p.EnableCheckpoint
	s.CheckpointMode = p.CheckpointMode
	s.HolderExecutable = p.HolderExecutable
	s.checkpointPlan = p.DiskPlan
}

// ServeAndWait owns the half of the sandbox lifecycle that is identical
// between cold start and restore: memfd + uffd va_report handler,
// vhost-blk backends, the launch server (guest→host mem_report /
// app_exited — and, cold only, the launch→MUX upgrade), the pinger,
// the ctl.sock snapshot server, the backend goroutine fan-out, signal
// escalation around CH, and the stats dump. The genuinely divergent
// parts — config resolution, the CH cmdline, the post-spawn settle
// protocol — stay in the callers via VMParams.BuildCmd / PostSpawn.
func ServeAndWait(p VMParams) (exitCode int, retErr error) {
	enabled := p.EnableCheckpoint
	if p.owner != nil {
		enabled = enabled || p.owner.spec.EnableCheckpoint
		if p.CheckpointMode == "" {
			p.CheckpointMode = p.owner.spec.CheckpointMode
		}
	}
	// Cold start and restore already diagnosed the option at their entry points.
	resolve := checkpointmode.Normalize
	if p.owner == nil && (p.Ctx == nil || !HasRuntimeOwner(p.Ctx)) {
		resolve = checkpointmode.ForInstance
	}
	mode, modeErr := resolve(enabled, p.CheckpointMode)
	if modeErr != nil {
		return -1, modeErr
	}
	p.CheckpointMode = mode
	if p.owner == nil {
		p.owner, _ = p.Ctx.Value(runtimeOwnerKey{}).(*Runtime)
	}
	if err := p.Ctx.Err(); err != nil {
		return -1, fmt.Errorf("sandbox start cancelled: %w", err)
	}
	var directDiskOwner *Runtime
	readiness := newReadinessEmitter(p.NotifyReadiness)
	var firstReadFatal error
	readFatal := func() error {
		readiness.mu.Lock()
		defer readiness.mu.Unlock()
		return firstReadFatal
	}
	var chProcessMu sync.RWMutex
	var chProcess *os.Process
	logf := p.Logf
	var usageManager *usage.Manager
	var usageSampler *usage.Sampler
	usageError := ""
	notifyReady := func() {

		readiness.mu.Lock()
		if firstReadFatal != nil {
			readiness.mu.Unlock()
			return
		}
		if r := p.owner; r != nil && r.deviceSet != nil && !r.commitLaunch() {
			readiness.mu.Unlock()
			return
		}
		if directDiskOwner != nil {
			directDiskOwner.mu.Lock()
			directDiskOwner.state = runtimeRunning
			directDiskOwner.mu.Unlock()
		}
		if r := p.owner; r != nil && r.readyDone != nil {
			r.mu.Lock()
			if r.state == runtimeStarting {
				r.state = runtimeRunning
				r.launchSucceeded = true
				r.readyOnce.Do(func() { close(r.readyDone) })
			}
			r.mu.Unlock()
		}
		if usageSampler != nil {
			usageSampler.Ready()
		}
		notify := readiness.commitReadyLocked()
		readiness.mu.Unlock()
		if notify != nil {
			notify(ReadinessReady)
		}
	}
	runDir := p.RunDir
	chSock := filepath.Join(runDir, "ch.sock")
	vsockBase := filepath.Join(runDir, "vsock.sock")
	launchSock := fmt.Sprintf("%s_%d", vsockBase, proto.LaunchPort)
	uffdSockPath := filepath.Join(runDir, "uffd.sock")
	ctlSockPath := filepath.Join(runDir, "ctl.sock")

	// backendCtx is the context the vhost / launch / va_report / ctl.sock
	// servers run under (and the stdio MUX bridge). Cancelled when CH
	// exits (or earlier via signal escalation); the deferred cancel is a
	// backstop for the early-error returns below.
	backendCtx, cancelBackendCause := context.WithCancelCause(VMLifecycleContext(p.Ctx))
	cancelBackends := func() { cancelBackendCause(context.Canceled) }
	defer cancelBackends()
	postSpawnCtx, cancelPostSpawn := context.WithCancel(p.Ctx)
	defer cancelPostSpawn()
	reportReadFatal := func(err error) {
		if err == nil {
			return
		}
		readiness.mu.Lock()
		if firstReadFatal != nil {
			readiness.mu.Unlock()
			return
		}
		firstReadFatal = fmt.Errorf("fatal sandbox I/O: %w", err)
		cause := firstReadFatal
		readiness.mu.Unlock()
		// Reporters never join workers. Termination is effective even while
		// this owner is synchronously waiting for PostSpawn/readiness.
		cancelPostSpawn()
		cancelBackendCause(cause)
		chProcessMu.RLock()
		process := chProcess
		chProcessMu.RUnlock()
		if process != nil {
			_ = process.Kill()
		}
		logf("sandbox fatal I/O: %v", cause)
	}

	// Background writeback reports directly, including while the frontend is
	// quiesced or idle. The reporter cancels and signals; it never joins workers.
	for _, d := range p.Disks {
		if d.Cow != nil {
			d.Cow.SetFatalHandler(reportReadFatal)
		}
	}

	// Exactly one stdio MUX at a time; which conn backs it changes across
	// launch → restore → attach. muxLink guards the pair so the snapshot
	// handler can re-attach (snapshot --resume) without racing teardown.
	var muxLink guestlink.MUXLink
	var stdioMu sync.RWMutex
	stdioMode := p.StdioMode
	currentStdio := func() stdio.Mode { stdioMu.RLock(); defer stdioMu.RUnlock(); return stdioMode }
	reattach := func() error {
		return muxLink.Reattach(backendCtx, &guestlink.HostClient{BasePath: vsockBase, Logf: logf}, currentStdio())
	}
	establishMUX := func(conn net.Conn, spec proto.StdioSpec) error {
		ss := stdio.StreamSetFor(spec)
		sess := mux.NewSession(conn, ss, mux.Options{})
		cleanup, err := currentStdio().Bridge(backendCtx, sess, ss)
		if err != nil {
			_ = sess.Close()
			return err
		}
		muxLink.Set(sess, cleanup)
		return nil
	}

	var sentry *sentryProcess
	var err error
	if p.Executor == executor.GVisor {
		sentry, err = newSentryProcess(backendCtx, p)
		if err != nil {
			return -1, err
		}
		defer func() { retErr = errors.Join(retErr, sentry.close()) }()
	}
	var memfd *memory.Memfd
	var dirty *memory.Dirty
	var uffdHandler *uffd.Handler
	var uffdHandlerMu sync.Mutex
	uffdReady := make(chan struct{})
	var vaReportSrv *uffd.VAReportServer
	if sentry == nil {
		// Memory setup. sandbox-ctl owns the memfd; CH inherits it via
		// cmd.ExtraFiles[0]=memfd. The uffd is created in CH's process and
		// handed back via SCM_RIGHTS in the va_report message.
		memfd, err = memory.Create("sandbox-"+p.SandboxID+"-ram", p.CapBytes)
		if err != nil {
			return -1, fmt.Errorf("memfd create: %w", err)
		}
		var backendGuard *uffd.BackendMemoryGuard
		defer func() {
			// Later defers have drained all consumers and the CH UFFD handler.
			// R owns this mapping cleanup independently of the detached holder.
			if r := p.owner; r != nil {
				r.mu.Lock()
				save := r.memorySave
				if save != nil && save.committed.Load() {
					save.physicalCleanup = func() error {
						started := time.Now()
						if err := memfd.Close(); err != nil {
							return err
						}
						if err := backendGuard.Close(); err != nil {
							logf("checkpoint: retired backend guard close: %v", err)
						}
						logf("checkpoint: retired backend mapping cleanup duration=%s", time.Since(started))
						return nil
					}
					r.mu.Unlock()
					return
				}
				r.mu.Unlock()
			}
			// Ordinary exit, aborted capture and startup failure stay synchronous.
			retErr = errors.Join(retErr, memfd.Close())
			retErr = errors.Join(retErr, backendGuard.Close())
		}()
		backendGuard, err = uffd.NewBackendMemoryGuard(memfd.FD(), memfd.Addr(), memfd.Size())
		if err != nil {
			return -1, fmt.Errorf("protect backend memory: %w", err)
		}
		dirty, err = memory.NewDirty(uint64(memfd.Size()))
		if err != nil {
			return -1, err
		}

		// AddressMap is shared between the va_report server (registers
		// ProcessCH on receive) and the uffd Handler (Locate on each fault).
		addrMap := uffd.NewAddressMap(uint64(memfd.Size()))
		if err := addrMap.RegisterVMA(uffd.ProcessBackend, uint64(memfd.Addr()), uint64(memfd.Size()), 0); err != nil {
			return -1, fmt.Errorf("addrmap register backend: %w", err)
		}

		// uffdHandler is constructed inside the va_report OnReady callback
		// once we have CH's uffd fd. Held here so the deferred Close can
		// reach it after ctx cancellation.

		defer func() {
			uffdHandlerMu.Lock()
			h := uffdHandler
			uffdHandlerMu.Unlock()
			if h != nil {
				_ = h.Close()
			}
		}()

		vaReportSrv = &uffd.VAReportServer{
			Path:              uffdSockPath,
			AddrMap:           addrMap,
			Logf:              logf,
			HandshakeDeadline: p.VAReportDeadline,
			OnReady: func(uffdFD int, vaStart, size, memfdOffset uint64) error {
				numWorkers := 0
				if p.SnapCfg != nil && p.SnapCfg.Resources.Capacity.CPU > 0 {
					numWorkers = int(p.SnapCfg.Resources.Capacity.CPU)
				}
				h, err := uffd.NewWithBackendUffd(uffdFD, addrMap, uffd.Config{
					MemfdFD:    memfd.FD(),
					Dirty:      dirty,
					BackendVA:  memfd.Addr(),
					Size:       memfd.Size(),
					Source:     p.UffdSource,
					Context:    backendCtx,
					ReadFatal:  reportReadFatal,
					NumWorkers: numWorkers,
					Logf:       logf,
				})
				if err != nil {
					return err
				}
				h.Start()
				vaReportSrv.OnAdopted = h.PageTraceAdoptionObserver()
				uffdHandlerMu.Lock()
				uffdHandler = h
				close(uffdReady)
				uffdHandlerMu.Unlock()
				logf("uffd handler: adopted CH uffd region #0 fd=%d size=%d", uffdFD, size)
				return nil
			},
			OnRegister: func(uffdFD int, vaStart, size, memfdOffset uint64) error {
				uffdHandlerMu.Lock()
				h := uffdHandler
				uffdHandlerMu.Unlock()
				if h == nil {
					return fmt.Errorf("OnRegister called before OnReady (no handler yet)")
				}
				if err := h.AddUffd(uffdFD, vaStart, size, memfdOffset); err != nil {
					return err
				}
				logf("uffd handler: attached additional region fd=%d size=%d", uffdFD, size)
				return nil
			},
		}
		if err := vaReportSrv.Listen(); err != nil {
			return -1, fmt.Errorf("va_report listen: %w", err)
		}
		defer vaReportSrv.Stop()
	}

	// vhost-blk backends. Each logical disk (root + data disks) expands to its
	// vhost device(s) in CH --disk order: overlay → ro erofs base (blkN) then
	// rw ext4 upper (blkN+1); single → one rw ext4 (blkN). The device sockets
	// blk0.sock, blk1.sock, … are numbered in this order, fixing the guest's
	// /dev/vd[a,b,c…]. diskServers groups, per logical disk, the writable Cow's
	// snapshot view plus DiffPath/OwnedDiff lifecycle metadata.
	var servers []*vhost.Server // all vhost servers, in device order
	var devs []servedDevice     // CH --disk args, in device order
	var snapDisks []SnapDiskRef // per logical disk: writable diff for snapshot
	addServer := func(sock string, backend vhost.Backend, label, path string, ro bool, budget *vhost.DiskIOBudget) error {
		s := vhost.NewServer(sock, backend, logf)
		s.SetIOBudget(budget)
		if vhost.DynamicSlot(backend) {
			s.EnableCapacityChange()
		}
		s.SetReadFatal(reportReadFatal)
		s.SetDirtyTracker(dirty.Mark)
		s.SetMemoryLoader(func(ctx context.Context, off, length uint64) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-backendCtx.Done():
				return context.Cause(backendCtx)
			case <-uffdReady:
			}
			uffdHandlerMu.Lock()
			h := uffdHandler
			uffdHandlerMu.Unlock()
			return h.EnsureLoaded(ctx, off, length)
		})
		s.EnableStats(label, path)
		s.SetMemfd(memfd.Inode(), memfd.Bytes())
		if err := s.Listen(); err != nil {
			return err
		}
		servers = append(servers, s)
		devs = append(devs, servedDevice{sock: sock, readonly: ro})
		return nil
	}
	stopServers := func() {
		for _, s := range servers {
			s.Stop()
		}
	}
	// Early errors must cancel readiness/source waits before draining queues,
	// and drain all backends before deferred handler/memfd destruction.
	defer func() { cancelBackends(); stopServers() }()
	if sentry == nil && p.owner != nil && p.owner.deviceSet != nil {
		budgets := deviceIOBudgets(p.DiskIO, p.owner.spec.Disks)
		for i, b := range p.owner.deviceSet.DeviceBackends() {
			if err := addServer(filepath.Join(runDir, fmt.Sprintf("blk%d.sock", i)), b, fmt.Sprintf("blk%d", i), "unbound", b.ReadOnly(), budgets[i]); err != nil {
				stopServers()
				return -1, err
			}
		}
	}

	restoreSet, restoredShapes, err := restoredDiskBackends(p.Disks, p.SnapCfg)
	if err != nil {
		return -1, err
	}
	if restoreSet != nil && sentry != nil {
		if p.SentryImages == nil {
			return -1, errors.New("missing gvisor execution state")
		}
		if err := sentry.disks.open(backendCtx, p.Disks, p.SnapCfg, p.DiskIO); err != nil {
			return -1, err
		}
		for _, d := range p.Disks {
			snapDisks = append(snapDisks, snapshotDiskRef(d))
		}
	}
	if restoreSet != nil && sentry == nil {
		devIndex := 0
		backends := restoreSet.DeviceBackends()
		budgets := deviceIOBudgets(p.DiskIO, restoredShapes)
		for _, d := range p.Disks {
			if d.Overlay {
				if err := addServer(filepath.Join(runDir, fmt.Sprintf("blk%d.sock", devIndex)), backends[devIndex], fmt.Sprintf("blk%d", devIndex), d.BasePath, true, budgets[devIndex]); err != nil {
					return -1, err
				}
				devIndex++
			}
			if err := addServer(filepath.Join(runDir, fmt.Sprintf("blk%d.sock", devIndex)), backends[devIndex], fmt.Sprintf("blk%d", devIndex), d.DiffPath, false, budgets[devIndex]); err != nil {
				return -1, err
			}
			devIndex++
			snapDisks = append(snapDisks, snapshotDiskRef(d))
		}
	}

	// guestlink.LaunchServer: guest→host management short-conns on
	// <vsock-base>_5000. Both cold and restore need this for the
	// periodic mem_report (sandbox-local resctl.MemoryController) and app_exited.
	// Cold additionally upgrades the hello/launch_ack conn to the stdio
	// MUX (OnMUXReady); restore's MUX comes from the reverse channel
	// (PostSpawn → guestlink.OpenMUXViaRestore), so OnMUXReady stays nil there and
	// the placeholder Spec is never sent (guest doesn't re-hello after a
	// restore).
	launch := &guestlink.LaunchServer{
		Path:              launchSock,
		Spec:              p.LaunchSpec,
		DeferLaunch:       p.owner != nil && p.owner.deviceSet != nil,
		StartTimeout:      p.StartTimeout,
		AppNotifyDeadline: p.AppNotifyDeadline,
		Logf:              logf,
		OnAppStarted: func(pid int) {
			logf("guest reports user app pid=%d", pid)
			if p.ReadyOnAppStarted && (p.owner == nil || p.owner.deviceSet == nil) {
				notifyReady()
			}
		},
		OnAppExited: func(code int) { logf("guest reports user app exited code=%d", code) },
		// Open the cold observation barrier synchronously before launch_ack is
		// acknowledged to the guest. The reporter starts immediately after the
		// guest's launch path; deferring this to a separate LaunchAckDone waiter
		// could ACK and then discard its first report due to scheduler ordering.
		OnLaunchAck: func() {
			if p.Memory != nil {
				p.Memory.StartCold(p.Ctx)
				p.Memory.StartSensor(p.Ctx)
			}
			if p.owner != nil && p.Hooks != nil {
				// Settled is node-control notification, not part of the Guest
				// launch handshake. Keep the local memory observation barrier
				// above synchronous, but never let a slow controller delay ACK.
				go func() {
					if err := p.Hooks.Settled(); err != nil {
						logf("settled: %v", err)
					}
				}()
			}
		},
		OnMemReport: func(report proto.MemReport) bool {
			if p.Memory != nil {
				return p.Memory.SubmitGuestReport(report)
			}
			return true
		},
	}
	if r := p.owner; r != nil {
		launch.OnEnvironmentExited = r.recordEnvironmentExit
	}
	if r := p.owner; r != nil && r.deviceSet != nil {
		r.notifyInitialReady = notifyReady
		launch.OnInitialLaunchState = r.observeInitialLaunch
		launch.GateCompletedExit = r.spec.acceptCompletedRun
		launch.OnLaunchFailure = func(err error) {
			r.mu.Lock()
			if r.launchFailure == nil {
				r.launchFailure = err
			}
			r.mu.Unlock()
			r.requestClose()
		}
	}

	if p.WireLaunchMUX {
		launch.OnMUXReady = func(conn net.Conn, established proto.StdioSpec) {
			if err := establishMUX(conn, established); err != nil {
				logf("stdio MUX bridge: %v", err)
				if launch.OnLaunchFailure != nil {
					launch.OnLaunchFailure(err)
				}
				return
			}
			logf("stdio MUX established (tty=%v stdin=%v stdout=%v stderr=%v)",
				established.TTY, established.Stdin, established.Stdout, established.Stderr)
		}
	}
	if err := launch.Listen(); err != nil {
		stopServers()
		return -1, err
	}

	// guestlink.Pinger drives the host→guest health probe. Started by PostSpawn
	// (cold: after launch handshake; restore: after restore_ack). 0 ping
	// timeout → no forced timeout (resolved to config.NoForcedTimeout, since the
	// ping RoundTrip dials and DialRaw needs a finite value).
	pingTO := p.PingTimeout
	if pingTO <= 0 {
		pingTO = config.NoForcedTimeout
	}
	pinger := &guestlink.Pinger{
		Client: &guestlink.HostClient{BasePath: vsockBase, Logf: logf},
		Cfg:    guestlink.PingerConfig{FatalThreshold: p.PingFatalThreshold, Timeout: pingTO},
		Stats:  &guestlink.PingStats{},
		Logf:   logf,
	}

	if r := p.owner; r != nil && r.deviceSet != nil {
		pinger.OnInitialLaunchState = r.observeInitialLaunch
	}

	if p.SnapCfg != nil && p.SnapCfg.Usage.Enabled {
		sampleInterval, flushInterval, usageErr := p.SnapCfg.Usage.Intervals()
		if usageErr == nil {
			usageErr = os.MkdirAll(p.BaseDir, 0o755)
		}
		var epoch [16]byte
		if usageErr == nil {
			_, usageErr = rand.Read(epoch[:])
		}
		if usageErr == nil {
			usageManager, usageErr = usage.Open(p.BaseDir, p.SandboxID, fmt.Sprintf("%x", epoch), time.Now(), sampleInterval, flushInterval)
		}
		if usageErr == nil {
			if sentry != nil {
				usageSampler, usageErr = usage.NewGVisorSampler(usageManager, p.Cgroup.LocalPath(), usageOverlays(p), pinger.Client, nil)
			} else {
				usageSampler, usageErr = usage.NewSampler(usageManager, p.SnapCfg.Resources.Capacity.CPU, logicalDiskCount(p), pinger.Client, p.Balloon, nil)
			}
		}
		if usageErr != nil {
			// A failed sampler has released the freshly opened manager without
			// saving. Do not expose or close that uninitialized run as live usage.
			usageManager = nil
			usageError = usageErr.Error()
			logf("usage unavailable: %v", usageErr)
		}
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if usageSampler != nil {
				usageSampler.Stop(ctx)
			}
		}()
	}

	// Port-forward listeners. Built here so the snapshot handler can pause
	// + collapse active relays around quiesce (symmetric with the pinger);
	// started below alongside the other backend servers.
	forwarder := NewForwarder(vsockBase, logf)
	if sentry != nil {
		forwarder.dial = sentry.forwardDial(forwarder.dial)
		sentry.warmForwards = len(p.Forwards) > 0
	}
	cgroupPath := ""
	if p.Cgroup != nil {
		cgroupPath = p.Cgroup.LocalPath()
	}
	chExited := make(chan struct{})
	var chExitedOnce sync.Once
	var chExitObserved atomic.Bool
	markCHExited := func() {
		chExitObserved.Store(true)
		chExitedOnce.Do(func() { close(chExited) })
	}
	spawned := false
	defer func() {
		if !spawned {
			markCHExited()
		}
	}()
	currentCHProcess := func() processSignaler {
		chProcessMu.RLock()
		defer chProcessMu.RUnlock()
		if chProcess == nil {
			return nil
		}
		return chProcess
	}

	// ctl.sock server for snapshot requests. SnapshotHandler is the
	// shared bundle both Run and restore.Run use.
	snapDisks = bindCheckpointDisks(snapDisks, p.Disks)
	dirtyCollector := chapi.NewDirtyMemoryCollector(chapi.Client{Sock: chSock, RespDeadline: p.SnapCfg.CHApiDeadline()}, uint64(p.CapBytes))
	snapHandler := &SnapshotHandler{
		sentry: sentry,
		CaptureMemory: func(ctx context.Context) (*memory.CaptureView, error) {
			report, supported, err := dirtyCollector.Collect(ctx)
			if err != nil {
				return nil, err
			}
			if supported {
				for _, region := range report.Regions {
					if err := dirty.MergeWords(region.FileOffset, region.Size, region.Bitmap); err != nil {
						return nil, err
					}
				}
			}
			uffdHandlerMu.Lock()
			h := uffdHandler
			uffdHandlerMu.Unlock()
			if h == nil {
				return nil, fmt.Errorf("dirty memory: UFFD handler unavailable")
			}
			view, err := h.CaptureView()
			if err == nil {
				view.WorkingSetOnly = !supported
			}
			return view, err
		},
		EnableCheckpoint: enabled,
		CheckpointMode:   p.CheckpointMode,
		CheckpointDir:    filepath.Join(p.BaseDir, "checkpoint"),
		Cfg:              p.SnapCfg,
		PortableConfig:   p.PortableConfig,
		SourceBinding:    p.SourceBinding,
		MemoryBinding:    p.MemoryBinding,
		ManifestCfg:      p.ManifestCfg,
		Storage:          p.DiskStorage,
		Fetcher:          p.Fetcher,
		BundleReader:     p.BundleReader,
		BundleFetcher:    p.BundleFetcher,
		RefLocations:     p.RefLocations,
		CustomerKeyFn:    p.CustomerKeyFn,
		LocalCodec:       p.LocalCodec,
		LocalRequired:    p.LocalRequired,
		SandboxID:        p.SandboxID,
		Memfd:            memfd,
		Disks:            snapDisks,
		Servers:          servers,
		CHSock:           chSock,
		RunDir:           runDir,
		Pinger:           pinger,
		Forwarder:        forwarder,
		Reattach:         reattach,
		Memory:           p.Memory,
		usageSampler:     usageSampler,
		CHProcess:        currentCHProcess,
		Context:          backendCtx,
		Logf:             logf,
	}
	if p.owner != nil {
		snapHandler.runtime = p.owner
		snapHandler.CurrentRun = p.owner.spec.CurrentRun
		if p.DiskCurrentRun != nil {
			snapHandler.CurrentRun = p.DiskCurrentRun
		}
		if p.owner.hooks == nil {
			p.owner.hooks = p.Hooks
		}
	}
	// Runtime cleanup covers Launch and initialization failures. Restore closes
	// this borrower before its outer disk and directory-owner closers.
	if p.owner == nil || p.EnableCheckpoint {
		defer func() { retErr = errors.Join(retErr, snapHandler.closeCheckpointMaintenance()) }()
	}
	var checkpointOwner ctl.CheckpointOwner
	var checkpointOwnerMu sync.RWMutex
	publishCheckpointOwner := func() error {
		checkpointOwnerMu.Lock()
		defer checkpointOwnerMu.Unlock()
		if checkpointOwner.ID != "" {
			return nil
		}
		var err error
		checkpointOwner, err = ctl.PublishCheckpointOwner(snapHandler.CheckpointDir, ctlSockPath)
		return err
	}
	defer func() {
		checkpointOwnerMu.Lock()
		defer checkpointOwnerMu.Unlock()
		if checkpointOwner.ID != "" {
			_ = ctl.RemoveCheckpointOwner(snapHandler.CheckpointDir, checkpointOwner)
		}
	}()

	ctlSrv := &ctl.Server{
		CaptureStateHandler:      snapHandler.captureState,
		SnapshotAdmissionHandler: snapHandler.snapshotAdmission(backendCtx),
		SnapshotRejected:         snapHandler.rejectedCheckpoint,
		CheckpointListHandler: func(req ctl.Request) ([]ctl.DiffCheckpointRef, error) {
			if p.owner != nil {
				if err := p.owner.requireRunning(); err != nil {
					return nil, err
				}
			}
			refs, err := snapHandler.listCheckpoints(backendCtx)
			out := make([]ctl.DiffCheckpointRef, len(refs))
			for i, r := range refs {
				out[i] = ctl.CheckpointRef{DiffID: r.DiffID, MemoryID: r.MemoryID, ID: r.ID}
			}
			return out, err
		},
		CheckpointDeleteHandler: func(req ctl.Request) error {
			if p.owner != nil {
				if err := p.owner.requireRunning(); err != nil {
					return err
				}
			}
			checkpointOwnerMu.RLock()
			ownerID := checkpointOwner.ID
			checkpointOwnerMu.RUnlock()
			if req.CheckpointOwner != "" && req.CheckpointOwner != ownerID {
				return errors.New("checkpoint owner changed")
			}
			return snapHandler.deleteCheckpoints(backendCtx, req.CheckpointRefs, req.CheckpointSources)
		},
		Path: ctlSockPath,
		Logf: logf,
		ResourceStatsHandler: func(_ ctl.Request) (ctl.Response, error) {
			stats, err := readCurrentResourceStats(p.SandboxID, p.SnapCfg, cgroupPath, func() bool {
				chProcessMu.RLock()
				defer chProcessMu.RUnlock()
				return chProcess != nil && !chExitObserved.Load()
			})
			return ctl.Response{ResourceStats: &stats}, err
		},
		UsageHandler: func(req ctl.Request) (ctl.Response, error) {
			view := usage.View{Enabled: p.SnapCfg != nil && p.SnapCfg.Usage.Enabled, ReadError: usageError}
			if usageManager != nil {
				view = usageManager.View()
				if usageError != "" {
					view.ReadError = usageError
				}
			}
			if req.UsageHistory {
				if usageManager == nil {
					return ctl.Response{}, errors.New("usage history unavailable; read the saved file offline")
				}
				body, err := usagereader.MarshalHistory(p.SandboxID, usageManager.History, view.SavedEnd, req.UsageCursor, req.UsageLimit)
				return ctl.Response{SandboxID: p.SandboxID, Usage: body}, err
			}
			body, err := json.Marshal(view)
			return ctl.Response{SandboxID: p.SandboxID, Usage: body}, err
		},
		SnapshotHandler: func(req ctl.Request) (ctl.Response, error) {
			if p.owner != nil {
				if err := p.owner.requireRunning(); err != nil {
					return ctl.Response{}, err
				}
			}
			return snapHandler.handle(req, cgroupPath, chExited)
		},
		ExportHandler: func(req ctl.Request) (ctl.Response, error) {
			if p.owner != nil {
				if err := p.owner.requireRunning(); err != nil {
					return ctl.Response{}, err
				}
			}
			return snapHandler.handleExport(req, cgroupPath, chExited)
		},
		ExecHandler: func(conn net.Conn, req ctl.Request) {
			if p.owner != nil {
				if err := p.owner.requireRunning(); err != nil {
					defer conn.Close()
					_ = ctl.WriteMessage(conn, ctl.Response{Type: ctl.TypeError, Msg: err.Error()})
					return
				}
			}
			execCtx, admitted := forwarder.beginExec(backendCtx, conn)
			if !admitted {
				defer conn.Close()
				_ = ctl.WriteMessage(conn, ctl.Response{Type: ctl.TypeError, Msg: "exec unavailable during capture"})
				return
			}
			defer forwarder.endExec(conn)
			guestlink.ServeExecRequest(execCtx, conn, req, vsockBase, logf)
		},
	}
	diskOwner := p.owner
	if diskOwner == nil && restoreSet != nil {
		// Direct restore.Run still owns the public ctl socket. It does not
		// expose a Runtime handle, but uses the same disk controller.
		diskOwner = &Runtime{lifeCtx: backendCtx, state: runtimeStarting}
		directDiskOwner = diskOwner
	}
	if diskOwner != nil {
		r := diskOwner
		r.diskSnapshot = snapHandler
		if snapHandler.Storage == nil {
			snapHandler.Storage = r.diskStorage
		}
		r.diskFatal = reportReadFatal
		if restoreSet != nil {
			r.spec.restoreDisks(&p, restoredShapes)
			r.checkpointOwner = p.CheckpointOwner
			defer func() { r.checkpointOwner = nil }()
			r.sandboxID = p.SandboxID
			r.baseDir = p.BaseDir
			r.diskStorage = p.DiskStorage
			r.diskCache = p.DiskCache
			r.diskBackends = restoreSet
			r.diskLaunch = LaunchSpec{Storage: p.DiskStorage, ManifestConfig: p.ManifestCfg, Fetcher: p.Fetcher, BundleReader: p.BundleReader, BundleFetcher: p.BundleFetcher, RefLocations: p.RefLocations, SourceBinding: p.SourceBinding}
			r.initDiskInventory(p.SnapCfg, p.Disks)
		}
		ctlSrv.DiskBindHandler = func(req ctl.BindDiskRequest) error { return r.BindDisk(backendCtx, req) }
		ctlSrv.DiskBindLiveHandler = r.BindDiskWithFiles
		ctlSrv.DiskListHandler = func() (ctl.DiskStateReport, error) { return r.ListDataDisks(backendCtx) }
		defer func() {
			cancelBackends()
			r.markExiting()
			r.opsWG.Wait()
			stopServers()
			retErr = errors.Join(retErr, r.closeBoundDisks())
		}()
	}
	if r := p.owner; r != nil {
		r.mu.Lock()
		r.reaped = chExited
		r.environmentActive = p.SnapCfg.Launch.EffectiveSystemd() != "off"
		if r.spec.RunID == "" {
			var err error
			r.spec.RunID, err = resolveRuntimeRunID(p.RunID, p.DiskCurrentRun)
			if err != nil {
				r.mu.Unlock()
				return -1, err
			}
			logf("runtime identity sandbox=%s run=%s", p.SandboxID, r.spec.RunID)
		}
		r.sandboxID = p.SandboxID
		ctlSrv.ShutdownHandler = r.prepareShutdown
		r.shutdownGrace = time.Duration(p.SnapCfg.StopGraceSeconds()) * time.Second
		r.shutdownGuest = func(ctx context.Context) error {
			pauseCtx, cancelPause := context.WithTimeout(ctx, chShutdownGrace)
			pauseErr := pinger.PauseContext(pauseCtx)
			cancelPause()
			if pauseErr != nil {
				logf("shutdown ping drain: %v; attempting shutdown within the original deadline", pauseErr)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			remaining, ok := ctx.Deadline()
			if !ok {
				return errors.New("shutdown requires an owner deadline")
			}
			resp, err := pinger.Client.RoundTripContext(ctx, &proto.Message{Type: proto.TypeShutdown}, time.Until(remaining))
			if err != nil {
				return err
			}
			if resp.Type != proto.TypeAck {
				return fmt.Errorf("Guest shutdown: %s: %s", resp.Type, resp.Msg)
			}
			return nil
		}
		r.launch = launch
		r.runDir = runDir
		r.listCheckpoints = snapHandler.listCheckpoints
		r.deleteCheckpoint = func(ctx context.Context, ref artifact.CheckpointRef, sources ctl.CheckpointSources) error {
			return snapHandler.deleteCheckpoints(ctx, []ctl.CheckpointRef{ref}, &sources)
		}
		r.stats = func() (ctl.Response, error) { return ctlSrv.ResourceStatsHandler(ctl.Request{}) }
		r.snapshot = func(ctx context.Context, req ctl.Request) (ctl.Response, error) {
			op, cancel := context.WithCancel(ctx)
			stop := context.AfterFunc(backendCtx, cancel)
			defer cancel()
			defer stop()
			return snapHandler.handleContext(op, req, cgroupPath, chExited)
		}
		r.export = func(ctx context.Context, req ctl.Request) (ctl.Response, error) {
			op, cancel := context.WithCancel(ctx)
			stop := context.AfterFunc(backendCtx, cancel)
			defer cancel()
			defer stop()
			return snapHandler.handleExportContext(op, req, cgroupPath, chExited)
		}
		r.execSession = func(ctx context.Context, spec *proto.ExecSpec) (net.Conn, proto.StdioSpec, error) {
			client, relay := net.Pipe()
			op, admitted := forwarder.beginExec(ctx, relay)
			if !admitted {
				client.Close()
				relay.Close()
				return nil, proto.StdioSpec{}, errors.New("exec unavailable during capture")
			}
			stop := context.AfterFunc(backendCtx, func() { relay.Close() })
			conn, est, err := guestlink.OpenExec(op, pinger.Client, spec)
			if err != nil {
				stop()
				client.Close()
				relay.Close()
				forwarder.endExec(relay)
				return nil, proto.StdioSpec{}, err
			}
			go func() { defer stop(); defer forwarder.endExec(relay); guestlink.RelayExec(op, relay, conn) }()
			return client, est, nil
		}
		r.installLaunch = func(cfg *config.SandboxConfig, c0 *config.PortableSandboxConfig, spec LaunchSpec, disks []DiskBackend, ls *proto.LaunchSpec) error {
			// Launch invokes this closure while holding the owner lock.
			r.environmentActive = cfg.Launch.EffectiveSystemd() != "off"
			r.shutdownGrace = time.Duration(cfg.StopGraceSeconds()) * time.Second
			var backends []vhost.Backend
			var refs []SnapDiskRef
			for _, d := range disks {
				if d.Cow != nil {
					d.Cow.SetFatalHandler(reportReadFatal)
					if err := d.Cow.Err(); err != nil {
						return err
					}
				}
				backends = appendDiskBackend(backends, d)
				refs = append(refs, snapshotDiskRef(d))
			}
			r.diskCache = r.cache
			r.diskBackends = r.deviceSet
			r.diskLaunch = spec
			r.initDiskInventory(cfg, disks)
			snapHandler.Cfg = cfg
			snapHandler.PortableConfig = c0
			snapHandler.Storage = r.diskStorage
			snapHandler.SourceBinding = spec.SourceBinding
			snapHandler.ManifestCfg = spec.ManifestConfig
			if snapHandler.ManifestCfg == nil && spec.Storage != nil {
				snapHandler.ManifestCfg = spec.Storage.ManifestConfig()
			}
			snapHandler.Fetcher = launchFetcher(spec)
			snapHandler.BundleReader = spec.BundleReader
			snapHandler.BundleFetcher = spec.BundleFetcher
			snapHandler.RefLocations = spec.RefLocations
			snapHandler.CustomerKeyFn = launchKey(spec)
			snapHandler.LocalCodec = launchCodec(spec)
			snapHandler.LocalRequired = launchRequired(spec)
			snapHandler.Disks = bindCheckpointDisks(refs, disks)
			stdioMu.Lock()
			stdioMode = spec.Stdio
			r.consoleTTY.Store(spec.Stdio.TTY)
			stdioMu.Unlock()
			launch.StartTimeout = cfg.StartTimeoutDuration()
			if err := forwarder.Start(backendCtx, spec.Forwards); err != nil {
				return err
			}
			if err := r.deviceSet.Bind(backends); err != nil {
				return err
			}
			if sentry == nil {
				index := 0
				for _, d := range disks {
					if d.Overlay {
						servers[index].Stats().SetOrigin(d.BasePath)
						index++
					}
					servers[index].Stats().SetOrigin(d.DiffPath)
					index++
				}
			}
			// Publish launch only after every backend and its capture provenance exists.
			if enabled {
				if f := r.spec.checkpointPlan.Following(); f != nil {
					snapHandler.initializeFollowingMaintenance(backendCtx, f, publishCheckpointOwner)
				} else if err := snapHandler.startCheckpointMaintenance(backendCtx, r.checkpointOwner); err != nil {
					return err
				}
				if r.spec.checkpointPlan.Following() == nil {
					r.checkpointMaintenance = snapHandler.checkpointMaintenance
				}
				if err := publishCheckpointOwner(); err != nil {
					return err
				}
			}
			return launch.SetSpec(ls)
		}
		r.mu.Unlock()
		// No cleanup may race launch resource construction or publication.
	}

	if err := ctlSrv.Listen(); err != nil {
		stopServers()
		return -1, fmt.Errorf("ctl.sock listen: %w", err)
	}
	if enabled && (p.owner == nil || p.EnableCheckpoint) {
		if f := p.DiskPlan.Following(); f != nil {
			snapHandler.initializeFollowingMaintenance(backendCtx, f, publishCheckpointOwner)
		} else if err := snapHandler.startCheckpointMaintenance(backendCtx, p.CheckpointOwner); err != nil {
			ctlSrv.Stop()
			return -1, err
		}
		if err := publishCheckpointOwner(); err != nil {
			ctlSrv.Stop()
			return -1, err
		}
	}

	defer ctlSrv.Stop()
	// Listen has completed and cleanup is registered. A connection made now
	// can wait in the kernel accept queue until ctlSrv.Serve starts below.
	readiness.notifyControlReady()
	// By function return the servers are already stopped (explicit
	// cancelBackends()+backendWG.Wait() below), so this just closes the
	// MUX conn and runs the bridge cleanup (restores the terminal in tty
	// mode, drains the guest→host pumps).
	defer muxLink.Teardown()

	var backendWG sync.WaitGroup
	defer func() { cancelBackends(); backendWG.Wait() }()
	backendWG.Add(len(servers) + 2) // vhost servers + launch + ctl
	for _, s := range servers {
		go func() { defer backendWG.Done(); _ = s.Serve(backendCtx) }()
	}
	go func() { defer backendWG.Done(); _ = launch.Serve(backendCtx) }()
	if vaReportSrv != nil {
		backendWG.Add(1)
		go func() { defer backendWG.Done(); _ = vaReportSrv.Serve(backendCtx) }()
	}
	if p.owner != nil {
		p.owner.mu.Lock()
		p.owner.captureResponsesDone = ctlSrv.ResponsesDone()
		p.owner.stopFrozenBackends = func() {
			cancelPostSpawn()
			cancelBackends()
		}
		if sentry == nil && (p.TapFile != nil || p.SnapCfg != nil && p.SnapCfg.Network.TAP != "") {
			p.owner.resetFrozenTaps = func() bool {
				started := time.Now()
				err := (chapi.Client{Sock: chSock, RespDeadline: 2 * time.Second}).ResetTap()
				if err == nil && p.TapFile != nil {
					err = p.TapFile.Close()
				}
				// All failures, including old CH returning 404, retain the existing
				// synchronous SIGKILL + wait path. Never resume a committed VM.
				logf("checkpoint: reset TAP duration=%s err=%v", time.Since(started), err)
				return err == nil
			}
		}
		p.owner.mu.Unlock()
	}
	go func() { defer backendWG.Done(); _ = ctlSrv.Serve(backendCtx) }()

	// Optional periodic lazy-load stats logger (observe a slow remote/cache or
	// backed-up fault queue in real time; quiet once warm). Ends on backendCtx.
	if p.StatsInterval > 0 {
		backendWG.Add(1)
		go func() {
			defer backendWG.Done()
			lazyStatsTicker(backendCtx, p.StatsInterval, func() *uffd.Handler {
				uffdHandlerMu.Lock()
				defer uffdHandlerMu.Unlock()
				return uffdHandler
			}, servers, logf)
		}()
	}

	// Port-forward accept loops run under backendCtx (they end when CH
	// exits / the run unwinds). A bad listener (e.g. fd= not a socket)
	// aborts the run. Close on the way out tears down listeners + relays.
	if err := forwarder.Start(backendCtx, p.Forwards); err != nil {
		cancelBackends()
		backendWG.Wait()
		return -1, fmt.Errorf("port-forward: %w", err)
	}
	defer forwarder.Close()

	defer pinger.Stop()
	defer func() {
		if p.Memory != nil {
			p.Memory.Stop()
		}
	}()

	// memfd is cmd.ExtraFiles[0] → CH fd 3; an optional tapfd-handoff queue
	// fd is appended next → CH fd 4 (referenced by --net fd= / restore net_fds).
	tapFDNum := 0
	if p.TapFile != nil {
		tapFDNum = 4
	}
	// CH --disk args in device order (root first, then data disks); BuildCmd
	// (CHCommand / restore config rewrite) emits one --disk per entry.
	diskArgs := make([]DiskArg, len(devs))
	for i, d := range devs {
		diskArgs[i] = DiskArg{Sock: d.sock, ReadOnly: d.readonly}
	}
	var cmd *exec.Cmd
	chStdioCleanup := func() {}
	if sentry != nil {
		if p.SentryImages == nil {
			cmd = sentry.command(backendCtx, "cold", sentry.id)
		} else {
			cmd, err = sentry.restoreCommand(backendCtx)
			if err != nil {
				return -1, err
			}
		}
		cmd.Stderr = os.Stderr
	} else {
		cmd, chStdioCleanup, err = p.BuildCmd(CmdEnv{
			Memfd:     memfd,
			CHSock:    chSock,
			Disks:     diskArgs,
			VsockBase: vsockBase,
			UffdSock:  uffdSockPath,
			RunDir:    runDir,
			TapFDNum:  tapFDNum,
			NetMAC:    p.NetMAC,
		})
	}
	if err != nil {
		cancelBackends()
		backendWG.Wait()
		return -1, fmt.Errorf("build CH cmd: %w", err)
	}
	defer func() {
		if !spawned {
			chStdioCleanup()
		}
	}()
	// fd=3 ← memfd in CH (after stdin/out/err). New process group keeps
	// CH out of sandbox-ctl's controlling-terminal foreground group, so
	// terminal-generated ^C/^\/^Z don't hit CH directly — sandbox-ctl
	// owns signal handling (below).
	if sentry == nil {
		cmd.ExtraFiles = []*os.File{memfd.File()}
	}
	if p.TapFile != nil {
		if sentry != nil {
			attachSentryQueue(cmd, p)
		}
		cmd.ExtraFiles = append(cmd.ExtraFiles, p.TapFile)
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := p.Cgroup.ConfigureSysProcAttr(cmd.SysProcAttr); err != nil {
		cancelBackends()
		backendWG.Wait()
		return -1, fmt.Errorf("cgroup: configure CH process: %w", err)
	}

	// sandbox-ctl registers this stream before Admit so an early shutdown cannot
	// fall between admission and CH signal registration. Library callers without
	// that context retain the original local registration behavior.
	sigCh := runSignalsFromContext(p.Ctx)

	// A shutdown received while BuildCmd or any preceding setup was in flight
	// must not create a new VM. The retained signal is consumed below only when
	// CH crossed this final pre-spawn boundary.
	if err := p.Ctx.Err(); err != nil {
		cancelBackends()
		backendWG.Wait()
		return -1, fmt.Errorf("sandbox start cancelled: %w", err)
	}
	var remote *os.File
	if sentry != nil {
		endpoint, err := sentry.attach(cmd)
		if err != nil {
			cancelBackends()
			backendWG.Wait()
			return -1, err
		}
		remote = endpoint
	}
	spawnErr := startCH(cmd, p.NetnsFile)
	if remote != nil {
		remote.Close()
	}
	if err := spawnErr; err != nil {
		cancelBackends()
		backendWG.Wait()
		return -1, fmt.Errorf("spawn CH: %w", err)
	}
	spawned = true
	chProcessMu.Lock()
	// Publish the immutable drain together with CHProcess. Both capture
	// handlers synchronize with this write before accessing the drain.
	if sentry == nil && cgroupPath != "" {
		snapHandler.throttle = newThrottleDrain(cmd.Process.Pid, p.SnapCfg.Resources.Control.CgroupFD >= 3)
	}
	chProcess = cmd.Process
	chProcessMu.Unlock()
	if readFatal() != nil {
		_ = cmd.Process.Kill()
	}
	chPid := cmd.Process.Pid
	// The launch-recovery and usage harnesses consume the CH process markers.
	executorName := "CH"
	if sentry != nil {
		executorName = "gvisor"
	}
	logf("%s started pid=%d", executorName, chPid)
	if usageSampler != nil {
		usageSampler.Start(backendCtx, chPid)
	}
	// This goroutine is the sole reaper on every post-spawn path, including
	// failed restore setup. WNOWAIT keeps native process counters readable.
	doneCh := make(chan error, 1)
	var doneOnce, finalOnce sync.Once
	reportDone := func(e error) { doneOnce.Do(func() { doneCh <- e }) }
	finalCH := func(ctx context.Context) {
		finalOnce.Do(func() {
			if usageSampler != nil {
				usageSampler.FinalCH(ctx)
			}
		})
	}
	if p.owner != nil {
		// LocalPath is a process-local /proc/self/fd reference. Persist only
		// the controller's canonical pathname, proven to name that same
		// already opened cgroup, so recovery in a new process can use it.
		var identity *memorycheckpoint.VMMIdentity
		if p.Cgroup != nil && p.Cgroup.Active() {
			local, localErr := os.Stat(cgroupPath)
			named, namedErr := os.Stat(p.Cgroup.Path)
			if localErr == nil && namedErr == nil && os.SameFile(local, named) {
				vmm, err := memorycheckpoint.IdentifyVMM(chPid, p.Cgroup.Path)
				if err == nil {
					identity = &vmm
				} else {
					logf("checkpoint: deferred VMM exit unavailable: %v", err)
				}
			} else {
				logf("checkpoint: deferred VMM exit unavailable: source cgroup identity differs")
			}
		}
		p.owner.mu.Lock()
		p.owner.vmmIdentity = identity
		p.owner.retireFrozenRuntime = func() {
			ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
			defer cancel()
			// Seal shared usage before retirement. A late reaper must not
			// publish after the new execution owns the shared path.
			finalOnce.Do(func() {
				if usageSampler != nil {
					usageSampler.RetireCH(ctx)
				}
			})
			p.owner.stopForExit()
			logf("checkpoint: VMM execution retired; physical exit pending")
			reportDone(nil)
		}
		p.owner.mu.Unlock()
	}
	go func() {
		var info unix.Siginfo
		waitIDErr := observeCHExit(func() error {
			return unix.Waitid(unix.P_PID, chPid, &info, unix.WEXITED|unix.WNOWAIT, nil)
		}, func() {
			chExitObserved.Store(true)
			if p.owner != nil {
				// WNOWAIT only observes the child. Do not cancel the CommandContext
				// before cmd.Wait reaps it, or a normal CH exit is rewritten to
				// context.Canceled. Mark the owner closing; stopForExit runs after Wait.
				p.owner.markExiting()
			}
		}, finalCH)
		if waitIDErr != nil {
			logf("CH exit waitid: %v", waitIDErr)
		}
		waitErr := cmd.Wait()
		// Publish actual reaping before owner locks or cancellation callbacks:
		// cleanup latency must not keep the Guest shutdown escalation alive.
		markCHExited()
		chStdioCleanup()
		logf("%s process reaped: %v", executorName, waitErr)
		if p.owner != nil {
			p.owner.stopForExit()
		}
		cancelPostSpawn()
		cancelBackends()
		reportDone(waitErr)
	}()

	if r := p.owner; r != nil {
		defer func() { r.stopForExit(); r.workMu.Lock(); r.workMu.Unlock(); r.opsWG.Wait() }()
	}

	// PingFatalThreshold wiring: when the threshold is hit (opt-in),
	// SIGTERM CH so cmd.Wait returns; waitForCHWithSignalEscalation then
	// escalates to SIGKILL after chShutdownGrace if CH doesn't drain.
	pinger.SetOnFatal(func(err error) {
		snapHandler.capture.mu.Lock()
		snapHandler.capture.fatalPing = true
		snapHandler.capture.mu.Unlock()
		logf("pinger fatal threshold (%d) hit: %v — SIGTERMing CH pid=%d",
			pinger.Cfg.FatalThreshold, err, chPid)
		if p.owner != nil {
			p.owner.mu.Lock()
			frozen := p.owner.memorySave != nil
			p.owner.mu.Unlock()
			if frozen {
				_ = cmd.Process.Kill()
				return
			}
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
	})

	// Sentry can publish its control socket before the restored kernel
	// accepts tasks. No management relay may exec inside a partial kernel.
	if sentry != nil {
		if err = sentry.waitRunning(postSpawnCtx); err == nil {
			if p.TapFile != nil {
				_ = p.TapFile.Close()
			} // the launcher now owns the queue
			err = sentry.startLinks(backendCtx, vsockBase, launchSock)
		}
		if err != nil {
			_ = cmd.Process.Kill()
			<-doneCh
			return -1, err
		}
	}
	if err := p.PostSpawn(PostSpawnCtx{
		Ctx:          postSpawnCtx,
		Cmd:          cmd,
		Pinger:       pinger,
		Launch:       launch,
		EstablishMUX: establishMUX,
		Hooks:        p.Hooks,
		Memory:       p.Memory,
		CHSock:       chSock,
		Logf:         logf,
		NotifyReady:  notifyReady,
	}); err != nil {
		if readFatal() != nil || !runShutdownRequested(p.Ctx) {
			_ = cmd.Process.Kill()
			<-doneCh
			cancelBackends()
			backendWG.Wait()
			if fatal := readFatal(); fatal != nil {
				return -1, fatal
			}
			return -1, err
		}
		// A retained signal interrupted the synchronous restore barrier. Keep
		// backend services alive and fall through so the queued signal drives
		// the normal CH shutdown/escalation protocol.
		logf("post-spawn interrupted by shutdown: %v", err)
	}

	var shutdownDeadline func() time.Time
	if p.owner != nil {
		shutdownDeadline = p.owner.shutdownFinalDeadline
	}
	var requestStop func(context.Context) error
	if sentry != nil {
		requestStop = func(ctx context.Context) error {
			deadline, _ := ctx.Deadline()
			reply, err := pinger.Client.RoundTripContext(ctx, &proto.Message{Type: proto.TypeShutdown}, time.Until(deadline))
			if err != nil {
				return err
			}
			if reply.Type != proto.TypeAck {
				return fmt.Errorf("gvisor: shutdown rejected: %s", reply.Msg)
			}
			return nil
		}
	}
	waitErr := waitForCHWithSignalEscalation(doneCh, sigCh, cmd.Process, chPid, chSock, cgroupPath, p.SnapCfg.CHApiDeadline(), chShutdownGrace, logf, chShutdownOptions{requestStop: requestStop, throttle: snapHandler.throttle, deadline: shutdownDeadline, frozen: func() bool {
		snapHandler.capture.mu.Lock()
		capturing := snapHandler.capture.active || snapHandler.capture.terminal
		snapHandler.capture.mu.Unlock()
		if capturing {
			return true
		}
		if p.owner == nil {
			return false
		}
		p.owner.mu.Lock()
		defer p.owner.mu.Unlock()
		return p.owner.memorySave != nil
	}})
	cancelBackends()
	backendWG.Wait()
	exit := 0
	if waitErr != nil {
		if exitErr, ok := waitErr.(*exec.ExitError); ok {
			exit = exitErr.ExitCode()
		} else {
			return -1, fmt.Errorf("CH wait: %w", waitErr)
		}
	}
	logf("%s exited code=%d", executorName, exit)

	// Route stats through log.Default().Writer(): when stdio.Bridge ran
	// in tty mode it CRLF-wrapped that writer (paired with makeRaw), so
	// these multi-line blocks don't stairstep on a still-raw terminal.
	statsW := log.Default().Writer()
	for _, s := range servers {
		_, _ = s.WriteStatsTo(statsW)
	}
	uffdHandlerMu.Lock()
	h := uffdHandler
	uffdHandlerMu.Unlock()
	if h != nil {
		writeUffdStats(statsW, h.Stats())
	}
	if p.StatsJSONPath != "" {
		bundle := statsBundle{
			Servers:     servers,
			StartUnixNs: p.StartUnixNs,
			EndUnixNs:   time.Now().UnixNano(),
		}
		if h != nil {
			bundle.Uffd = h.Stats()
			bundle.UffdRAMSize = p.CapBytes
		}
		if pinger.Stats != nil {
			snap := pinger.Stats.Snapshot()
			bundle.Ping = &snap
		}
		if err := writeStatsJSON(p.StatsJSONPath, bundle); err != nil {
			logf("stats json write %s: %v", p.StatsJSONPath, err)
		} else {
			logf("stats json written to %s", p.StatsJSONPath)
		}
	}
	if fatal := readFatal(); fatal != nil {
		return -1, fatal
	}
	return exit, nil
}

// startCH starts cmd. When netnsFile is non-nil the fork/exec runs on a thread
// moved into that network namespace (https://github.com/kuasar-sandbox/connector/blob/main/docs/tapfd.md#optional-netns-descriptor), so CH — and thus the
// guest's virtio-net — lives inside the tap's netns; otherwise CH starts in the
// host netns. cmd.Process is populated by the time this returns.
func startCH(cmd *exec.Cmd, netnsFile *os.File) error {
	if netnsFile == nil {
		return cmd.Start()
	}
	errCh := make(chan error, 1)
	go func() {
		// setns(CLONE_NEWNET) changes only the calling thread's netns, so lock
		// the goroutine to its OS thread: the scheduler must not migrate us and
		// the change must not leak to other goroutines. We deliberately never
		// UnlockOSThread — this thread now sits in the tap's netns, so let the
		// runtime retire it when the goroutine returns rather than reuse it for
		// host-netns work.
		runtime.LockOSThread()
		if err := unix.Setns(int(netnsFile.Fd()), unix.CLONE_NEWNET); err != nil {
			errCh <- fmt.Errorf("setns(CLONE_NEWNET): %w", err)
			return
		}
		// fork/exec inherits this thread's netns → CH lands in the tap's netns.
		errCh <- cmd.Start()
	}()
	return <-errCh
}

// Cold launch fixes topology before loading a workload. A restore already
// carries its concrete disks. A slot has one ext4 device when activated.
func usageOverlays(p VMParams) []bool {
	overlay := make([]bool, logicalDiskCount(p))
	for i := range overlay {
		if p.owner != nil && p.owner.deviceSet != nil {
			overlay[i] = p.owner.spec.Disks[i].Overlay
		} else {
			overlay[i] = p.Disks[i].Overlay
		}
	}
	return overlay
}

func logicalDiskCount(p VMParams) int {
	if p.owner != nil && p.owner.deviceSet != nil {
		return len(p.owner.spec.Disks)
	}
	return len(p.Disks)
}
