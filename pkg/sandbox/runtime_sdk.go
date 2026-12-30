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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestbundle "github.com/kuasar-sandbox/accelerator/pkg/manifest/bundle"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/ingest"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/internal/checkpointmode"
	"github.com/kuasar-sandbox/sandboxer/internal/diskpolicy"
	"github.com/kuasar-sandbox/sandboxer/internal/executor"
	"github.com/kuasar-sandbox/sandboxer/internal/runidentity"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/guestlink"
	"github.com/kuasar-sandbox/sandboxer/pkg/internal/sentrynet"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
	"github.com/kuasar-sandbox/sandboxer/pkg/resctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/stdio"
	"github.com/kuasar-sandbox/sandboxer/pkg/tapfd"
	"github.com/kuasar-sandbox/sandboxer/pkg/uffd"
	"github.com/kuasar-sandbox/sandboxer/pkg/vhost"
)

type RuntimeDiskSpec struct {
	// Preserve a bound dynamic slot's negotiated VMM features at its saved nonzero geometry.
	capacityChange   bool
	Slot             bool
	Name             string
	Overlay          bool
	BaseCapacity     int64
	WritableCapacity int64
}

// RuntimeSpec fixes the base VM shape. It contains no workload or credentials.
type RuntimeSpec struct {
	// Executor is kvm, gvisor or auto. The SDK zero value requires KVM.
	Executor         string
	HolderExecutable string // executable used by detached holder launchers
	RunID            string // exact execution generation; empty generates a fresh identity
	EnableCheckpoint bool
	// Deprecated: only selects automatic Live reception (including BindDisk). New checkpoints use local.
	CheckpointMode                  string
	LiveFrom                        []live.Input
	LiveFiles                       map[int]*os.File
	LiveRefs                        []string // Complete inventory from the same Live publication.
	CurrentRun                      *artifact.CurrentRun
	preparedHost                    *preparedHostIdentity
	acceptCompletedRun              bool // standalone Run only; never a running SDK Launch
	checkpointPlan                  *CheckpointDiskPlan
	checkpointOwner                 *diffstore.DirectoryOwner
	checkpointReleaseSources        func() error
	Kernel, Bundle, Cmdline         string
	Resources                       config.ResourcesConfig
	Network                         NetworkDeviceSpec
	Disks                           []RuntimeDiskSpec
	Timeouts                        config.TimeoutsConfig
	Usage                           config.UsageConfig
	SandboxID, PathID               string
	CHBinary, RuntimeRoot, BaseRoot string
	Console                         stdio.Console
	PingFatalThreshold              int
	StatsJSONPath                   string
	StatsInterval                   time.Duration
	NotifyReadiness                 ReadinessNotify
	// OnSentryNetworkReady runs once for an external Sentry NIC after netstack
	// is configured, before guest launch/restore. The port owner can enable the
	// current attachment here. Return an error to abort and clean up the target.
	// The caller still owns port reconciliation, release and publication.
	OnSentryNetworkReady func(context.Context) error
	logf                 func(string, ...any) // executable adapter only; SDK defaults to sandbox-sdk
}

// NetworkDeviceSpec is host-only. Acquired TAP/namespace descriptors are owned
// by Runtime; the provider's original descriptors remain caller-owned.
type NetworkDeviceSpec struct {
	TAP, MAC string
	TapFD    *config.TapFDConfig
}

// GuestNetworkSpec is configured only when the workload launches.
type GuestNetworkSpec struct {
	IP, Nexthop, Hostname, Interface string
	MTU                              int
}

// LaunchSpec includes the entire workload, including ephemeral overrides.
// Storage and Bundle selectors are borrowed: callers must keep them open until
// Wait returns an exit result or Close completes. A canceled Wait does not end
// the borrowing. Credentials creates runtime-owned storage using an explicit key.
// Caller-specified diff paths are never removed by Runtime.
type LaunchSpec struct {
	legacyAccess          *RunOptions
	coldPreparation       *coldPreparation
	sourceProof           *runSourceIdentity
	Root                  config.RootConfig
	Disks                 []config.DiskConfig
	Network               GuestNetworkSpec
	Process               config.LaunchConfig
	Mounts                []config.MountConfig
	Files, EphemeralFiles []config.FileConfig
	Init                  []config.InitConfig
	Metadata              map[string]string
	Stdio                 stdio.Mode
	Forwards              []ForwardSpec
	Storage               *artifact.ProcessStorage
	ManifestConfig        *config.ManifestConfig
	Credentials           *ArtifactCredentials
	Fetcher               fetch.Fetcher
	BundleReader          *manifestbundle.Reader
	BundleFetcher         *manifestbundle.ManifestFetcher
	RefLocations          config.RefLocations
	SourceBinding         *RunSourceBinding
	PortableConfig        *config.PortableSandboxConfig
}

// ArtifactCredentials scopes artifact access without consulting process env.
type ArtifactCredentials struct {
	Config      *config.ManifestConfig
	CustomerKey ingest.CustomerKeyFunc
}
type SandboxSpec struct {
	Runtime RuntimeSpec
	Launch  LaunchSpec
}
type ExitResult struct {
	Code int
	Err  error
}
type runtimeState uint8

const (
	runtimeStarting runtimeState = iota
	runtimeReady
	runtimeLaunching
	runtimeRunning
	runtimeClosing
	runtimeClosed
)

func (s runtimeState) String() string {
	return [...]string{"starting", "runtime_ready", "launching", "running", "closing", "closed"}[s]
}

type runtimeOwnedDisk struct {
	reader    diffstore.BlockReader
	base      diffstore.BlockReader
	cow       *diffstore.Disk
	diffPath  string
	ownedDiff bool
}

// Runtime owns one VM and its service goroutines. Wait observes cleanup;
// Shutdown requests normal Guest stop. Close reclaims resources and waits for
// the same retained result, including after a committed frozen capture.
type Runtime struct {
	environmentActive        bool
	environmentExit          *proto.EnvironmentExit
	environmentProtocolError error
	physicalRetirement       bool
	shutdown                 *runtimeShutdown
	shutdownGuest            func(context.Context) error
	shutdownGrace            time.Duration
	memorySave               *checkpointMemorySave
	stopFrozenBackends       func()
	resetFrozenTaps          func() bool
	retireFrozenRuntime      func()
	vmmIdentity              *memorycheckpoint.VMMIdentity
	diskSnapshot             *SnapshotHandler
	diskLaunch               LaunchSpec
	diskInventory            []diskEntry
	diskStateMu              sync.RWMutex
	diskBackends             *vhost.BackendSet // includes restored devices
	diskCache                *diffstore.Cache  // may be borrowed on restore
	diskStorage              *artifact.ProcessStorage
	diskFatal                func(error)
	diskOwned                []runtimeOwnedDisk          // writers created by BindDisk
	liveBindAttempts         map[string]*liveBindAttempt // capture gate
	liveBindOwners           []*artifact.LiveOwner       // mu
	liveBindAccess           []io.Closer                 // capture gate; closed after VM readers

	checkpointCleanup                  func() error
	checkpointOwner                    *diffstore.DirectoryOwner
	checkpointMaintenance              *diffstore.DirectoryMaintenance
	checkpointMaintenanceClose         func() error
	listCheckpoints                    func(context.Context) ([]artifact.DiffCheckpointRef, error)
	deleteCheckpoint                   func(context.Context, artifact.CheckpointRef, ctl.CheckpointSources) error
	consoleTTY                         atomic.Bool
	mu                                 sync.Mutex
	opsWG                              sync.WaitGroup
	launchContext                      context.Context
	launchSucceeded                    bool
	completedRun                       bool // exact-token successful terminal outcome, without readiness
	initialLaunchToken                 string
	initialLaunchState                 proto.InitialLaunchState
	initialLaunchChanged               chan struct{}
	launchDone                         chan struct{}
	notifyInitialReady                 func()
	launchFailure                      error
	workMu                             sync.Mutex // joins launch preparation before releasing artifact resources
	state                              runtimeState
	spec                               RuntimeSpec
	sandboxID, pathID, runDir, baseDir string
	startUnixNs                        int64
	lifeCtx                            context.Context
	cancelLife                         context.CancelCauseFunc
	stopSignals                        context.CancelFunc
	signals                            chan os.Signal
	deviceSet                          *vhost.BackendSet
	launch                             *guestlink.LaunchServer
	cgroup                             *resctl.CgroupController
	hooks                              *resctl.ControllerHooks
	balloon                            *resctl.BalloonController
	tapFile, netnsFile                 *os.File
	metaIP                             string
	identity                           *runidentity.Guard
	hostProjection                     config.PortableProjection
	disks                              []runtimeOwnedDisk
	cache                              *diffstore.Cache
	cacheStop                          func()
	storage                            *artifact.ProcessStorage
	ownedStorage                       *artifact.ProcessStorage
	liveOwner                          *artifact.LiveOwner
	ownLiveOwner                       bool
	ownStorage                         bool
	reaped                             <-chan struct{} // actual VMM Wait, before resource cleanup
	exitDone                           chan struct{}
	captureResponsesDone               <-chan struct{}
	exit                               ExitResult
	closeOnce                          sync.Once
	cleanupOnce                        sync.Once
	engineStarted                      bool
	readyDone                          chan struct{}
	readyOnce                          sync.Once
	snapshot                           func(context.Context, ctl.Request) (ctl.Response, error)
	export                             func(context.Context, ctl.Request) (ctl.Response, error)
	stats                              func() (ctl.Response, error)
	execSession                        func(context.Context, *proto.ExecSpec) (net.Conn, proto.StdioSpec, error)
	installLaunch                      func(*config.SandboxConfig, *config.PortableSandboxConfig, LaunchSpec, []DiskBackend, *proto.LaunchSpec) error
	logf                               func(string, ...any)
}

func (s RuntimeSpec) config() *config.SandboxConfig {
	c := &config.SandboxConfig{Resources: s.Resources, Timeouts: s.Timeouts, Usage: s.Usage,
		Boot:    config.BootConfig{Kernel: s.Kernel, Runtime: s.Bundle, Cmdline: s.Cmdline},
		Network: config.NetworkConfig{TAP: s.Network.TAP, MAC: s.Network.MAC, TapFD: s.Network.TapFD}}
	if len(s.Disks) > 0 && s.Disks[0].Overlay {
		c.Boot.Root.Overlay = &config.OverlayConfig{}
	}
	return c
}
func (s LaunchSpec) config(base *config.SandboxConfig) (*config.SandboxConfig, error) {
	c := *base
	c.Boot.Root = s.Root
	c.Boot.Disks = s.Disks
	c.Launch = s.Process
	c.Mounts = s.Mounts
	c.Files = s.Files
	c.EphemeralFiles = s.EphemeralFiles
	c.Init = s.Init
	c.Metadata = s.Metadata
	c.Network.IP = s.Network.IP
	c.Network.MTU = s.Network.MTU
	c.Network.Nexthop = s.Network.Nexthop
	c.Network.Hostname = s.Network.Hostname
	c.Network.Interface = s.Network.Interface
	return cloneSDKConfig(&c)
}

func runtimeDeviceSpecs(disks []RuntimeDiskSpec) ([]vhost.BlockDeviceSpec, error) {
	if len(disks) > 1+config.MaxDataDisks {
		return nil, errors.New("runtime disk count exceeds supported layout")
	}
	names := map[string]bool{}
	if len(disks) == 0 {
		return nil, errors.New("runtime spec: at least root disk is required")
	}
	var out []vhost.BlockDeviceSpec
	for i, d := range disks {
		if i > 0 {
			if d.Name == "" || names[d.Name] {
				return nil, fmt.Errorf("runtime disk %d requires a unique name", i)
			}
			names[d.Name] = true
		}
		if d.Slot && (i == 0 || d.Overlay || d.BaseCapacity != 0) {
			return nil, errors.New("runtime slot must be a single writable data disk")
		}
		if d.BaseCapacity%vhost.SectorSize != 0 || d.WritableCapacity%vhost.SectorSize != 0 {
			return nil, fmt.Errorf("runtime disk %d capacity is not sector-aligned", i)
		}
		if err := diffstore.ValidateWritableSize(d.WritableCapacity); err != nil && !(d.Slot && d.WritableCapacity == 0) {
			return nil, fmt.Errorf("runtime disk %d: %w", i, err)
		}
		if d.Overlay {
			if d.BaseCapacity <= 0 {
				return nil, fmt.Errorf("runtime disk %d: overlay base capacity required", i)
			}
			out = append(out, vhost.BlockDeviceSpec{Capacity: d.BaseCapacity, ReadOnly: true})
		} else if d.BaseCapacity != 0 {
			return nil, fmt.Errorf("runtime disk %d: single disk cannot expose separate base capacity", i)
		}
		out = append(out, vhost.BlockDeviceSpec{Capacity: d.WritableCapacity, Slot: d.Slot, CapacityChange: d.capacityChange})
	}
	return out, nil
}
func validateRuntimeSpec(s RuntimeSpec) error {
	if s.Kernel == "" || s.Bundle == "" {
		return errors.New("runtime spec: boot.kernel and boot.runtime are required")
	}
	if _, err := runtimeDeviceSpecs(s.Disks); err != nil {
		return err
	}
	return config.ForExecutor(s.Executor).ValidateRuntime(s.config())
}
func StartRuntime(ctx context.Context, spec RuntimeSpec) (_ *Runtime, retErr error) {
	if spec.CurrentRun != nil {
		if err := spec.CurrentRun.Validate(); err != nil {
			return nil, err
		}
		if spec.SandboxID != spec.CurrentRun.SandboxID {
			return nil, errors.New("current disk retention requires matching sandbox identity")
		}
		copy := *spec.CurrentRun
		spec.CurrentRun = &copy
	}
	return startRuntime(ctx, spec, spec.preparedHost)
}

// preparedHostIdentity either carries Run's checked projection or binds a
// source-derived shape to the host paths checked by StartRuntime. Exact host
// bindings prevent a preparation from being consumed by a different startup.
type preparedHostIdentity struct {
	kernel, bundle string
	projection     config.PortableProjection
	sourceCold     bool // derive this run's C0 from a source baseline and the target boot identities
	sourceProof    *runSourceIdentity
}

func startRuntime(ctx context.Context, spec RuntimeSpec, prepared *preparedHostIdentity) (_ *Runtime, retErr error) {
	mode, err := checkpointmode.ForInstance(spec.EnableCheckpoint, spec.CheckpointMode)
	if err != nil {
		return nil, err
	}
	spec.CheckpointMode = mode
	spec.Executor, err = executor.Cold(spec.Executor)
	if err != nil {
		return nil, err
	}
	if spec.OnSentryNetworkReady != nil && (spec.Executor != executor.GVisor || !sentrynet.Enabled(spec.config().Network)) {
		return nil, errors.New("network activation requires gvisor and a TAP")
	}
	if spec.Executor == executor.GVisor {
		if err := validateSentryRuntime(spec); err != nil {
			return nil, err
		}
	}
	if err := ValidateCheckpointCapacity(spec.config(), spec.EnableCheckpoint); err != nil {
		return nil, err
	}
	if len(spec.LiveFrom) > 0 && !spec.EnableCheckpoint {
		return nil, errors.New("Live sources require enable-checkpoint")
	}
	spec.LiveFrom = append([]live.Input(nil), spec.LiveFrom...)
	spec.LiveRefs = append([]string(nil), spec.LiveRefs...)
	if spec.LiveFiles != nil {
		files := make(map[int]*os.File, len(spec.LiveFiles))
		for fd, file := range spec.LiveFiles {
			files[fd] = file
		}
		spec.LiveFiles = files
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateRuntimeSpec(spec); err != nil {
		return nil, err
	}
	spec.Disks = append([]RuntimeDiskSpec(nil), spec.Disks...)
	cfg, err := cloneSDKConfig(spec.config())
	if err != nil {
		return nil, err
	}
	spec.Resources = cfg.Resources
	spec.Network.TapFD = cfg.Network.TapFD
	diskLimits, err := cfg.Resources.DiffCOW.Limits()
	if err != nil {
		return nil, err
	}
	if spec.Executor == executor.GVisor && prepared != nil && prepared.sourceProof != nil {
		old := prepared
		checked, e := prepareSentryHost(cfg, old.sourceProof.boot.KernelRef, old.sourceProof.boot.RuntimeRef)
		if e != nil {
			return nil, e
		}
		checked.sourceProof = old.sourceProof
		prepared = &checked
	} else {
		prepared, err = resolvePreparedHostIdentity(cfg, prepared)
	}
	if err != nil {
		return nil, err
	}
	spec.preparedHost = prepared
	var host config.PortableProjection
	if prepared != nil {
		host = prepared.projection
	} else {
		var err error
		host, err = ResolvePortableProjection(cfg)
		if err != nil {
			return nil, err
		}
	}
	if host.RuntimeRef == "" || host.KernelRef == "" {
		return nil, errors.New("incomplete prepared host artifact identity")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sid := spec.SandboxID
	if sid == "" {
		sid = generateSandboxID()
	}
	if err := validateSandboxID(sid); err != nil {
		return nil, err
	}
	spec.RunID, err = resolveRuntimeRunID(spec.RunID, spec.CurrentRun)
	if err != nil {
		return nil, err
	}
	pathID, err := ResolvePathID(sid, spec.PathID)
	if err != nil {
		return nil, err
	}
	runtimeRoot := spec.RuntimeRoot
	if runtimeRoot == "" {
		runtimeRoot = "/run/sandbox"
	}
	baseRoot := spec.BaseRoot
	if baseRoot == "" {
		baseRoot = DefaultBaseRoot
	}
	chBinary := spec.CHBinary
	if chBinary == "" {
		chBinary = "cloud-hypervisor"
	}
	runDir := filepath.Join(runtimeRoot, pathID)
	identity, err := runidentity.Acquire(runDir, sid)
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithCancelCause(context.Background())
	signals := make(chan os.Signal, 4)
	engineCtx, stopSignals := newRunSignalContext(life, signals, nil)
	logf := spec.logf
	if logf == nil {
		logf = func(f string, a ...any) { log.Printf("[sandbox-sdk] "+f, a...) }
	}
	r := &Runtime{state: runtimeStarting, spec: spec, hostProjection: host, sandboxID: sid, pathID: pathID, runDir: runDir, baseDir: DefaultBaseDir(baseRoot, pathID), startUnixNs: time.Now().UnixNano(), lifeCtx: engineCtx, cancelLife: cancel, signals: signals, stopSignals: stopSignals, identity: identity, exitDone: make(chan struct{}), logf: logf}
	stopOperation := context.AfterFunc(ctx, func() { signals <- syscall.SIGTERM })
	defer stopOperation()
	r.spec.CHBinary = chBinary
	r.spec.RuntimeRoot = runtimeRoot
	r.spec.BaseRoot = baseRoot
	r.logf("runtime identity sandbox=%s run=%s", sid, spec.RunID)
	defer func() {
		if retErr != nil {
			if r.engineStarted {
				_ = r.Close()
			} else {
				r.cleanup()
			}
		}
	}()
	deviceSpecs, err := runtimeDeviceSpecs(spec.Disks)
	if err != nil {
		return nil, err
	}
	set, err := vhost.NewBackendSet(deviceSpecs)
	if err != nil {
		return nil, err
	}
	r.deviceSet = set
	capBytes, err := cfg.CapacityMemoryBytes()
	if err != nil {
		return nil, err
	}
	allocBytes, err := cfg.AllocatableMemoryBytes()
	if err != nil {
		return nil, err
	}
	startup, err := cfg.StartupBytes()
	if err != nil {
		return nil, err
	}
	if capBytes > uint64(^uint(0)>>1) {
		return nil, errors.New("runtime memory exceeds host address space")
	}
	initial := resctl.AlignedBudget(capBytes, startup)
	if err := resctl.ValidateBalloonSize(capBytes, resctl.TargetForBudget(capBytes, initial)); err != nil {
		return nil, err
	}
	if err := resctl.ValidateBalloonSize(capBytes, resctl.TargetForBudget(capBytes, allocBytes)); err != nil {
		return nil, err
	}
	chSock := filepath.Join(runDir, "ch.sock")
	if spec.Executor != executor.GVisor && (allocBytes < capBytes || initial < capBytes) {
		r.balloon = resctl.NewBalloonController(chSock, capBytes, cfg.CHApiDeadline(), r.logf)
	}
	// Each runtime admits a new CID; older holders keep their own accounts.
	hookOptions := resctl.ControllerHookOptions{SocketPath: cfg.Resources.Control.Controller, SandboxID: sid, Context: engineCtx, Logf: r.logf}
	hooks, err := resctl.NewControllerHooks(hookOptions, cfg)
	if err != nil {
		return nil, err
	}
	r.hooks = hooks
	initial, err = hooks.Admit(sid, 0)
	if err != nil {
		return nil, err
	}
	r.logf("initial cold Budget reserved=%d", initial)
	if r.balloon != nil {
		if err := r.balloon.SeedColdTarget(resctl.TargetForBudget(capBytes, initial)); err != nil {
			return nil, err
		}
	}
	cgCfg, err := resctl.BuildCgroupConfig(cfg)
	if err != nil {
		return nil, err
	}
	cgCfg.MemoryHighBytes = 0
	var cg *resctl.CgroupController
	if spec.Executor == executor.GVisor {
		cg, err = resctl.SetupGVisorCgroup(cfg)
	} else {
		cg, err = resctl.SetupCgroup(cgCfg)
	}
	if err != nil {
		return nil, err
	}
	r.cgroup = cg
	hooks.SetLocalCgroupPath(cg.LocalPath())
	var mc *resctl.MemoryController
	if spec.Executor == executor.GVisor {
		mc, err = resctl.NewGVisorMemoryController(resctl.MemoryControllerOptions{Config: cfg, CgroupPath: cg.LocalPath(), InitialBudget: capBytes, Logf: r.logf})
	} else {
		mc, err = resctl.NewMemoryController(resctl.MemoryControllerOptions{Config: cfg, CgroupPath: cg.LocalPath(), Balloon: r.balloon, Reservation: hooks, InitialBudget: initial, Logf: r.logf})
	}
	if err != nil {
		return nil, err
	}
	if cfg.Network.TAP != "" {
		if err := VerifyTAP(cfg.Network.TAP); err != nil {
			return nil, err
		}
	}
	var metaMAC string
	if spec.Executor == executor.GVisor && sentrynet.Enabled(cfg.Network) {
		f, meta, e := sentrynet.Acquire(ctx, cfg.Network)
		if e != nil {
			return nil, e
		}
		r.tapFile, metaMAC, r.metaIP = f, meta.MAC, meta.IP
		r.spec.Network.MAC = meta.MAC
	} else if cfg.Network.TapFD != nil {
		f, nsf, meta, e := tapfd.AcquireConfig(ctx, cfg.Network.TapFD)
		if e != nil {
			return nil, e
		}
		r.tapFile, r.netnsFile, metaMAC, r.metaIP = f, nsf, meta.MAC, meta.IP
		r.logf("tapfd: received tap fd (mac=%s ip=%s netns=%t)", meta.MAC, meta.IP, nsf != nil)
	}
	netMAC, _ := cfg.Network.Effective(metaMAC, "")
	baseReady := make(chan struct{})
	params := VMParams{Executor: spec.Executor, Ctx: engineCtx, SandboxID: sid, BaseDir: r.baseDir, RunDir: runDir,
		DiskIO:  NewDiskIOController(diskLimits),
		Balloon: r.balloon, Hooks: hooks, Memory: mc, Cgroup: cg, CapBytes: int64(capBytes), UffdSource: uffd.ZeroSource{},
		StdioMode: stdio.Mode{Console: spec.Console}, TapFile: r.tapFile, NetnsFile: r.netnsFile, NetMAC: netMAC,
		Logf: r.logf, StartUnixNs: r.startUnixNs, StatsJSONPath: spec.StatsJSONPath, StatsInterval: spec.StatsInterval,
		PingFatalThreshold: spec.PingFatalThreshold, VAReportDeadline: cfg.VAReportDeadline(), PingTimeout: cfg.PingDeadline(), AppNotifyDeadline: cfg.AppNotifyDeadline(),
		SnapCfg: cfg, WireLaunchMUX: true, ReadyOnAppStarted: true, NotifyReadiness: spec.NotifyReadiness,
		owner: r,
		BuildCmd: func(e CmdEnv) (*exec.Cmd, func(), error) {
			cmd := exec.Command(chBinary)
			consoleArg, cleanup, err := (stdio.Mode{Console: spec.Console}).SetupCHStdio(cmd)
			if err != nil {
				return nil, nil, err
			}
			_, kernelPath, _ := config.SchemeAndPath(cfg.Boot.Kernel)
			_, runtimePath, _ := config.SchemeAndPath(cfg.Boot.Runtime)
			args, err := CHCommandWithInitialBudget(cfg, initial, e.Disks, e.CHSock, e.VsockBase, kernelPath, runtimePath, e.UffdSock, consoleArg, e.TapFDNum, e.NetMAC)
			if err != nil {
				cleanup()
				return nil, nil, err
			}
			r.logf("CH args: %s", strings.Join(args, " "))
			if spec.Console.Kind == stdio.ConsoleStderr {
				cmd.Stdout = runtimeConsoleWriter{owner: r, dst: cmd.Stdout, tty: stdio.CRLF(cmd.Stdout)}
			}
			cmd.Args = append(cmd.Args, args...)
			return cmd, cleanup, nil
		},
		PostSpawn: func(pc PostSpawnCtx) error {
			ready := pc.Ctx
			if spec.Executor == executor.GVisor {
				// An older Runtime Bundle may never establish the private relay.
				var cancel context.CancelFunc
				ready, cancel = context.WithTimeout(ready, 30*time.Second)
				defer cancel()
			}
			select {
			case <-pc.Launch.RuntimeReady():
			case <-ready.Done():
				if spec.Executor == executor.GVisor {
					return fmt.Errorf("gvisor: waiting for sandbox-init, check boot.runtime compatibility: %w", ready.Err())
				}
				return ready.Err()
			}
			pc.Pinger.Start(pc.Ctx)
			if hooks.Enabled() {
				hooks.StartHeartbeat(pc.Ctx, 5*time.Second)
			}
			if err := pc.Ctx.Err(); err != nil {
				return err
			}
			if spec.NotifyReadiness != nil {
				spec.NotifyReadiness(ReadinessRuntimeReady)
			}
			r.mu.Lock()
			if r.state == runtimeStarting {
				r.state = runtimeReady
				close(baseReady)
			}
			r.mu.Unlock()
			return nil
		},
	}
	r.engineStarted = true
	go func() { code, err := ServeAndWait(params); r.finishExit(ExitResult{Code: code, Err: err}) }()
	select {
	case <-baseReady:
		stopOperation()
		r.mu.Lock()
		defer r.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if r.state != runtimeReady {
			return nil, errors.New("runtime exited during startup")
		}
		return r, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.exitDone:
		return nil, fmt.Errorf("runtime startup: %w", errors.Join(errors.New("runtime exited before runtime_ready"), r.exit.Err))
	}
}

func cloneSDKConfig(c *config.SandboxConfig) (*config.SandboxConfig, error) {
	if c == nil {
		return nil, errors.New("nil sandbox config")
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return nil, err
	}
	var out config.SandboxConfig
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	out.Resources.Control.CgroupFD = c.Resources.Control.CgroupFD
	return &out, nil
}
func (r *Runtime) Launch(ctx context.Context, spec LaunchSpec) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.spec.Executor == executor.GVisor {
		ctx = diskpolicy.WithOpaque(ctx)
	}
	if spec.Storage != nil && spec.Credentials != nil {
		return errors.New("launch: Storage and Credentials are mutually exclusive")
	}
	proof := spec.sourceProof
	if prepared := r.spec.preparedHost; prepared != nil && prepared.sourceProof != nil {
		proof = prepared.sourceProof
	}
	if proof != nil {
		// Validate before checkpoint preparation rewrites the source/disk graph.
		// A rejected source is an input error and leaves runtime_ready reusable.
		// An unbound base Runtime also accepts an intact RunSource.Apply result.
		if err := proof.validate(spec); err != nil {
			return err
		}
	}
	cfg, err := spec.config(r.spec.config())
	if err != nil {
		return err
	}
	if spec.SourceBinding == nil && spec.PortableConfig == nil {
		if err := config.ValidateMountPaths(cfg.Mounts); err != nil {
			return err
		}
	}
	if r.spec.Executor == executor.GVisor {
		if err := ValidateSentryLaunch(cfg, spec.Forwards); err != nil {
			return err
		}
		if err := sentrynet.ValidateLaunch(cfg.Network, r.metaIP); err != nil {
			return err
		}
		if sentrynet.Enabled(cfg.Network) {
			cfg.Network.Interface = "eth0"
		}
		if source := spec.PortableConfig; source != nil && (source.Network.Enabled != sentrynet.Enabled(cfg.Network) || source.Network.Interface != cfg.Network.Interface) {
			return errors.New("gvisor: launch network differs from portable topology")
		}
	}
	if err := config.ForExecutor(r.spec.Executor).ValidateCold(cfg); err != nil && spec.SourceBinding == nil {
		return err
	}
	discardMode, err := cfg.Resources.DiffCOW.DiscardMode()
	if err != nil {
		return err
	}
	r.mu.Lock()
	if r.state != runtimeReady {
		state := r.state.String()
		r.mu.Unlock()
		return fmt.Errorf("launch invalid in state %s", state)
	}
	if r.launch == nil || !r.launch.InitialLaunchStateSupported() {
		r.mu.Unlock()
		return errors.New("guest incompatible: initial_launch_state_v1 is required for Launch")
	}
	if discardMode == proto.DiscardManual && !r.launch.Ext4DiscardSupported() {
		r.mu.Unlock()
		return errors.New("guest incompatible: ext4_discard_v1 is required for resources.diff_cow.discard=manual; update boot.runtime")
	}
	if cfg.Launch.EffectiveSystemd() != "off" && !r.launch.SystemdSupported() {
		r.mu.Unlock()
		return errors.New("guest incompatible: systemd_v1 is required for launch.systemd; update boot.runtime")
	}
	r.initialLaunchToken = rand.Text()
	r.initialLaunchState = proto.InitialLaunchState{Token: r.initialLaunchToken, State: proto.InitialLaunchPending}
	r.initialLaunchChanged = make(chan struct{}, 1)
	r.launchDone = make(chan struct{})
	r.state = runtimeLaunching
	r.workMu.Lock()
	r.mu.Unlock()
	workHeld := true
	defer func() {
		if workHeld {
			r.workMu.Unlock()
		}
	}()
	opCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(r.lifeCtx, cancel)
	defer stop()
	ctx = opCtx
	fail := func(err error) error {
		if workHeld {
			workHeld = false
			r.workMu.Unlock()
		}
		_ = r.Close()
		return err
	}
	if spec.Storage == nil {
		credentials := ArtifactCredentials{Config: spec.ManifestConfig}
		if spec.Credentials != nil {
			credentials = *spec.Credentials
		}
		spec.ManifestConfig = credentials.Config
		spec.Storage, err = artifact.NewProcessStorageWithCustomerKey(credentials.Config, credentials.CustomerKey)
		if err != nil {
			return fail(err)
		}
		r.ownStorage = true
		r.ownedStorage = spec.Storage
	}
	r.storage = spec.Storage
	if len(r.spec.LiveFrom) > 0 {
		if r.storage.LiveOwner() != nil {
			return fail(errors.New("Live sources already have a receiving owner"))
		}
		owner, err := r.storage.NewLiveOwner(context.Background(), artifact.LiveOptions{Directory: filepath.Join(r.baseDir, "checkpoint"), Owner: r.sandboxID, Mode: r.spec.CheckpointMode, EnableCheckpoint: r.spec.EnableCheckpoint, Inputs: r.spec.LiveFrom, Files: r.spec.LiveFiles, Refs: r.spec.LiveRefs, RequiredRefs: artifact.KnownLiveRefs(cfg), Executable: r.spec.HolderExecutable})
		if err != nil {
			return fail(err)
		}
		r.liveOwner, r.ownLiveOwner = owner, true
		spec.Storage = spec.Storage.WithLiveOwner(owner)
		r.storage = spec.Storage
	} else {
		r.liveOwner = r.storage.LiveOwner()
	}
	if spec.legacyAccess == nil && (r.spec.EnableCheckpoint || (spec.SourceBinding != nil && spec.SourceBinding.Checkpoint != nil)) {
		checkpointStorage := opaqueLaunchStorage(spec)
		prepared, release, err := prepareColdCheckpoint(ctx, RunOptions{checkpointStorage: checkpointStorage, EnableCheckpoint: r.spec.EnableCheckpoint, CheckpointMode: r.spec.CheckpointMode, Cfg: cfg, PortableConfig: spec.PortableConfig, SourceBinding: spec.SourceBinding, ManifestCfg: launchManifestConfig(spec), Fetcher: launchFetcher(spec), BundleReader: spec.BundleReader, BundleFetcher: spec.BundleFetcher, RefLocations: spec.RefLocations, CustomerKeyFn: launchKey(spec), LocalCodec: launchCodec(spec), LocalRequired: launchRequired(spec), SandboxID: r.sandboxID, PathID: r.pathID, BaseRoot: r.spec.BaseRoot, CurrentRun: r.spec.CurrentRun})
		if err != nil {
			return fail(err)
		}
		r.checkpointCleanup = release
		r.spec.checkpointOwner = prepared.checkpointOwner
		r.spec.checkpointPlan = prepared.checkpointPlan
		r.spec.checkpointReleaseSources = prepared.checkpointReleaseSources
		cfg = prepared.Cfg
		spec.PortableConfig = prepared.PortableConfig
		spec.SourceBinding = prepared.SourceBinding
		if checkpointStorage == nil {
			spec.Fetcher = prepared.Fetcher
		}
		// An opaque Storage remains authoritative for subsequent file/Bundle
		// access too; introducing a public Fetcher override would discard it.
		spec.BundleReader = prepared.BundleReader
		spec.BundleFetcher = prepared.BundleFetcher
	}
	// Legacy Run already materializes a --from portable graph before deriving
	// the runtime shape. Keep SourceBinding as provenance, but do not bind the
	// same graph a second time during the SDK Launch adapter. Native SDK callers
	// still bind their portable graph exactly once here.
	if spec.SourceBinding != nil && spec.legacyAccess == nil {
		if err := bindRuntimeDiskGraph(cfg, spec.PortableConfig, spec.SourceBinding); err != nil {
			return fail(err)
		}
	}
	if len(cfg.Boot.Disks)+1 != len(r.spec.Disks) {
		return fail(fmt.Errorf("launch disk count mismatch"))
	}
	for i, shape := range r.spec.Disks {
		if i > 0 && cfg.Boot.Disks[i-1].Name != shape.Name {
			return fail(fmt.Errorf("launch disk %d identity mismatch", i))
		}
		var overlay bool
		if i == 0 {
			overlay = cfg.Boot.Root.Overlay != nil
		} else {
			overlay = cfg.Boot.Disks[i-1].Overlay != nil
		}
		if i > 0 && (cfg.Boot.Disks[i-1].Slot != nil) != shape.Slot {
			return fail(fmt.Errorf("launch disk %d slot mismatch", i))
		}
		if i > 0 && shape.Slot {
			d := cfg.Boot.Disks[i-1]
			declared, err := d.Slot.Capacity()
			if err != nil {
				return fail(err)
			}
			change := shape.WritableCapacity == 0 || shape.capacityChange
			if (declared == 0) != change || d.Unbound() && declared != shape.WritableCapacity {
				return fail(fmt.Errorf("launch disk %d slot capacity mode mismatch", i))
			}
		}
		if overlay != shape.Overlay {
			return fail(fmt.Errorf("launch disk %d layout mismatch", i))
		}
	}
	if err := config.ForExecutor(r.spec.Executor).ValidateCold(cfg); err != nil {
		return fail(err)
	}
	r.diskStorage, err = borrowLaunchDiskStorage(spec)
	if err != nil {
		return fail(err)
	}
	opener := FileStreamOpener(func(ctx context.Context, path string, ref manifest.Ref) (fetch.Stream, error) {
		return openLaunchFile(ctx, spec, path, ref, spec.RefLocations)
	})
	preparation := spec.coldPreparation
	reusedPreparation := preparation.reuse(r, spec, cfg)
	if !reusedPreparation {
		if err := canonicalizeConfiguredTarRefsWithOpener(ctx, cfg, spec.RefLocations, launchCodec(spec), launchRequired(spec), opener); err != nil {
			return fail(err)
		}
	}
	var diffKey [32]byte
	defer clear(diffKey[:])
	if launchCodec(spec) != nil {
		fn := launchKey(spec)
		if fn == nil {
			return fail(errors.New("launch encrypted storage requires customer key"))
		}
		diffKey, err = fn()
		if err != nil {
			return fail(err)
		}
	}
	if r.spec.EnableCheckpoint || r.spec.CurrentRun != nil {
		directory := filepath.Join(r.baseDir, "checkpoint")
		r.checkpointOwner = r.spec.checkpointOwner
		if r.checkpointOwner == nil && r.spec.checkpointPlan.Following() == nil {
			r.checkpointOwner, err = diffstore.LockDirectory(directory)
		}
		if err != nil {
			return fail(err)
		}
		if r.spec.checkpointPlan == nil {
			r.spec.checkpointPlan, err = PrepareCheckpointDiskPlan(cfg, nil, directory, nil)
			if r.spec.checkpointPlan != nil {
				r.spec.checkpointPlan.Ordinary = !r.spec.EnableCheckpoint
			}
			if err != nil {
				return fail(err)
			}
		}
	}
	if !reusedPreparation {
		preparation, err = preflightColdArtifacts(ctx, cfg, launchFetcher(spec), spec.RefLocations, r.baseDir, r.sandboxID, launchCodec(spec), diffKey, launchRequired(spec), opener, r.diskStorage, r.spec.checkpointPlan)
		if err != nil {
			return fail(err)
		}
	}
	if err := MaterializeImageDefaults(cfg, preparation.imageDefaults); err != nil {
		return fail(err)
	}
	if liveOwner := r.diskStorage.LiveOwner(); liveOwner != nil {
		if err := liveOwner.Seal(ctx, r.spec.RuntimeRoot); err != nil {
			return fail(err)
		}
	}
	var portable *config.PortableSandboxConfig
	if spec.PortableConfig != nil {
		// PortableConfig is a source baseline or an already projected local C0.
		// Source cold keeps the effective disk graph and derives new boot refs.
		// A local C0 has complete host disk bindings and no source ancestry; it
		// must still agree with the components retained by StartRuntime.
		if spec.SourceBinding != nil {
			if _, e := manifest.ParseRef(spec.SourceBinding.SandboxRef); e != nil {
				return fail(e)
			}
		}
		portable, err = spec.PortableConfig.Clone()
		if err == nil {
			fromSource := spec.sourceProof != nil || (r.spec.preparedHost != nil && r.spec.preparedHost.sourceCold)
			if fromSource {
				if spec.SourceBinding == nil {
					return fail(errors.New("source cold launch requires source binding"))
				}
				// The receipt above protects the original input. Checkpoint
				// preparation may have legitimately replaced its disk graph;
				// derive from that effective baseline without changing callers.
				portable.Boot.Kernel = r.hostProjection.KernelRef
				portable.Boot.Runtime = r.hostProjection.RuntimeRef
				// A separately started Runtime owns the boot parameters that
				// actually took effect, even when its source baseline differs.
				portable.Boot.Cmdline = cfg.Boot.Cmdline
				err = portable.Validate()
			} else {
				matched, matchErr := config.RuntimeContentMatches(portable.Boot.Runtime, r.hostProjection.RuntimeRef)
				if matchErr != nil {
					return fail(matchErr)
				}
				if !matched {
					return fail(errors.New("boot.runtime identity mismatch"))
				}
				if portable.Boot.Kernel != r.hostProjection.KernelRef {
					return fail(errors.New("boot.kernel identity mismatch"))
				}
			}
		}
	} else {
		if r.hostProjection.KernelRef == "" || r.hostProjection.RuntimeRef == "" {
			return fail(errors.New("ordinary launch requires complete host artifact identity"))
		}
		portable, err = config.ProjectPortableCold(cfg, r.hostProjection)
	}
	if err != nil {
		return fail(err)
	}
	// A new disk on an image or existing root can still carry a launch-local
	// alias. Bind its authenticated private identity before deriving the DIFF
	// base ID so retention and later capture see the very same disk graph.
	if artifact.HasLiveGraph(portable) {
		portable, err = r.storage.ScopeLiveGraph(portable)
		if err != nil {
			return fail(err)
		}
	}
	// Record the verified Guest features and the current VMM negotiation.
	// Old single-mount E artifacts stay byte-compatible.
	required := portable.RequiredDiskCapabilities()
	portable.Boot.DiskCapabilities = nil
	if required != (config.DiskCapabilities{}) {
		if err := required.CheckGuest(r.launch.DiskCapabilities()); err != nil {
			return fail(err)
		}
		if required.SlotV1 && r.spec.Executor != executor.GVisor {
			required.CapacityChange = r.capturedCapacityChange()
		}
		portable.Boot.DiskCapabilities = &required
	}
	if r.spec.EnableCheckpoint || r.spec.CurrentRun != nil {
		parent := ""
		if spec.SourceBinding != nil {
			parent = spec.SourceBinding.SandboxRef
		}
		bases, e := portable.Checkpointed(parent)
		if e != nil {
			return fail(e)
		}
		if e = r.spec.checkpointPlan.Bind(bases); e != nil {
			return fail(e)
		}
	}
	if r.spec.CurrentRun != nil {
		capacities := make([]int64, len(r.spec.Disks))
		for i, disk := range r.spec.Disks {
			capacities[i] = disk.WritableCapacity
		}
		parent := ""
		if spec.SourceBinding != nil {
			parent = spec.SourceBinding.SandboxRef
		}
		storage := r.storage
		if spec.legacyAccess != nil && spec.legacyAccess.checkpointStorage != r.storage {
			storage, err = artifact.NewProcessStorageWithLocalAccess(launchManifestConfig(spec), launchKey(spec), launchCodec(spec), launchRequired(spec), launchFetcher(spec))
			if err != nil {
				return fail(err)
			}
		}
		err = RetainCurrentDiskPlan(ctx, storage, r.checkpointOwner, r.spec.CurrentRun, cfg, portable, parent, r.spec.checkpointPlan, capacities, spec.RefLocations, RunOptions{SourceBinding: spec.SourceBinding, BundleReader: spec.BundleReader, BundleFetcher: spec.BundleFetcher, Fetcher: launchFetcher(spec)})
		if storage != r.storage {
			err = errors.Join(err, storage.Close())
		}
		if err != nil {
			return fail(err)
		}
	}
	cacheSize, dirtySize, err := cfg.Resources.DiffCOW.Bytes()
	if err != nil {
		return fail(err)
	}
	diskLimits, err := cfg.Resources.DiffCOW.Limits()
	if err != nil {
		return fail(err)
	}
	idleAfter, err := cfg.Resources.DiffCOW.CacheIdleDuration()
	if err != nil {
		return fail(err)
	}
	cache, stopCache, err := resctl.NewCacheWithBudget(r.lifeCtx, r.hooks, cacheSize, dirtySize, diskLimits.PerDisk.MaxDirtySize, idleAfter)
	if err != nil {
		return fail(err)
	}
	r.cache = cache
	r.cacheStop = stopCache
	// Retained readers must survive successful Launch's operation context.
	readCtx, cancelReads := context.WithCancel(VMLifecycleContext(r.lifeCtx))
	if r.spec.Executor == executor.GVisor {
		readCtx = diskpolicy.WithOpaque(readCtx)
	}
	stopReadCancel := context.AfterFunc(ctx, cancelReads)
	launched := false
	defer func() {
		stopReadCancel()
		if !launched {
			cancelReads()
		}
	}()
	var imageCfg *ImageConfig
	var logical []DiskBackend
	var freshOverlays uint16
	var overlaysReady chan struct{}
	prepare := func(root *config.RootConfig, index int, isRoot bool) (_ DiskBackend, retErr error) {
		var base, ro diffstore.BlockReader
		defer func() {
			if retErr != nil {
				if base != nil {
					_ = base.Close()
				}
				if ro != nil {
					_ = ro.Close()
				}
			}
		}()
		var diffURI, diffTemplate string
		var pure *config.DiskConfig
		if !isRoot {
			disk := &cfg.Boot.Disks[index-1]
			if disk.Disk != nil || disk.PureBlock {
				pure = disk
			}
		}
		if pure != nil {
			var e error
			var opts []diffstore.DiskOption
			if launchCodec(spec) != nil {
				opts = append(opts, diffstore.WithDiffEncryption(diffKey, launchRequired(spec)))
			}
			writer := root.Diff
			if writer == "" && !r.spec.EnableCheckpoint {
				writer = DefaultDiskDiffURI(r.baseDir, r.sandboxID, fmt.Sprintf("disk%d", index-1))
			}
			base, _, diffTemplate, e = openColdPlannedSource(readCtx, *pure, writer, r.diskStorage, spec.RefLocations, r.spec.checkpointPlan, index, opts...)
			if e != nil {
				return DiskBackend{}, e
			}
			diffURI = root.Diff
		} else if root.Overlay != nil {
			x, _, e := OpenRootImageBlockReaderWithOpener(readCtx, root.Base, launchFetcher(spec), spec.RefLocations, launchCodec(spec), launchRequired(spec), opener)
			if e != nil {
				return DiskBackend{}, e
			}
			ro = x
			diffURI, diffTemplate = root.Overlay.Diff, root.Overlay.DiffTemplate
			if root.Overlay.Base != "" {
				refs := append([]string{root.Overlay.Base}, root.Overlay.BaseFromRefs...)
				x, _, e := OpenLayeredBlockReaderWithOpener(readCtx, refs, launchFetcher(spec), spec.RefLocations, launchCodec(spec), launchRequired(spec), opener)
				if e != nil {
					return DiskBackend{}, e
				}
				base = x
			}
		} else {
			diffURI, diffTemplate = root.Diff, root.DiffTemplate
			if root.Base != "" {
				refs := append([]string{root.Base}, root.BaseFromRefs...)
				x, _, e := OpenLayeredBlockReaderWithOpener(readCtx, refs, launchFetcher(spec), spec.RefLocations, launchCodec(spec), launchRequired(spec), opener)
				if e != nil {
					return DiskBackend{}, e
				}
				base = x
			}
		}
		owned := diffURI == "" && !r.spec.EnableCheckpoint
		if owned {
			if err := os.MkdirAll(r.baseDir, 0755); err != nil {
				return DiskBackend{}, err
			}
			if isRoot {
				diffURI = DefaultDiffURIForBaseDir(r.baseDir, r.sandboxID)
			} else {
				diffURI = DefaultDiskDiffURI(r.baseDir, r.sandboxID, fmt.Sprintf("disk%d", index-1))
			}
		}
		_, diffPath, ok := config.SchemeAndPath(diffURI)
		if !ok {
			return DiskBackend{}, fmt.Errorf("invalid diff URI %q", diffURI)
		}
		if owned {
			defer func() {
				if retErr != nil {
					_ = os.Remove(diffPath)
				}
			}()
		}
		init, err := PrepareDiffWithStorage(readCtx, diffPath, diffTemplate, base, r.diskStorage, spec.RefLocations)
		if err != nil {
			return DiskBackend{}, err
		}
		opts := []diffstore.DiskOption{diffstore.WithCache(cache)}
		if r.spec.EnableCheckpoint {
			binding := r.spec.checkpointPlan.Disks[index]
			opts = append(opts, diffstore.WithCheckpoint(binding.DiffID, binding.BaseID))
		}
		if owned {
			opts = append(opts, diffstore.WithDiscardOnClose())
		}
		if launchCodec(spec) != nil {
			opts = append(opts, diffstore.WithDiffEncryption(diffKey, launchRequired(spec)))
		}
		// A configured template is only a fallback. Authorize initialization
		// only if this fresh writer actually consumed the built-in generator.
		if r.spec.Executor == executor.GVisor && (isRoot || root.Overlay != nil) && init.Template != nil {
			ref, err := config.ParseDiffTemplate(diffTemplate)
			if err != nil {
				return DiskBackend{}, err
			}
			if ref.Kind == config.DiffTemplateMkfs {
				if isRoot && root.Single() {
					return DiskBackend{}, errSentryEmptyRoot
				}
				// Keep the creation claim through Sentry attachment. Otherwise a
				// failed mount leaves a published but unusable empty filesystem.
				if overlaysReady == nil {
					overlaysReady = make(chan struct{})
				}
				opts = append(opts, diffstore.WithTemplatePublication(overlaysReady))
				create := init.Template
				init.Template = func() (diffstore.TemplateSource, error) {
					source, e := create()
					if e == nil {
						freshOverlays |= 1 << index
					}
					return source, e
				}
			}
		}
		cow, err := r.spec.checkpointPlan.OpenDisk(readCtx, diffPath, base, init, opts...)
		if err != nil {
			return DiskBackend{}, err
		}
		if reusedPreparation && r.spec.Executor != executor.GVisor {
			// Reuse metadata, never a prior pathname's filesystem verdict. This
			// is the actual combined view that will be bound to the runtime.
			if err := validateExt4BlockReader(ctx, cow); err != nil {
				return DiskBackend{}, errors.Join(fmt.Errorf("launch disk %d writable filesystem: %w", index, err), cow.Close())
			}
		}
		r.disks = append(r.disks, runtimeOwnedDisk{reader: ro, base: base, cow: cow, diffPath: diffPath, ownedDiff: owned})
		return DiskBackend{Overlay: root.Overlay != nil, Reader: ro, Cow: cow, BasePath: root.Base, DiffPath: diffPath, OwnedDiff: owned}, nil
	}
	root, err := prepare(&cfg.Boot.Root, 0, true)
	if err != nil {
		return fail(err)
	}
	logical = append(logical, root)
	if root.Reader != nil {
		imageCfg, err = LoadImageConfigFrom(root.Reader, root.Reader.Size())
		if err != nil {
			return fail(err)
		}
		r.logf("image config: cmd=%v entrypoint=%v workdir=%q env-keys=%d", imageCfg.Cmd, imageCfg.Entrypoint, imageCfg.WorkingDir, len(imageCfg.Env))
	} else {
		imageCfg = &ImageConfig{}
	}
	for i := range cfg.Boot.Disks {
		disk := &cfg.Boot.Disks[i]
		if disk.Slot != nil && disk.Binding == nil {
			logical = append(logical, DiskBackend{Slot: true})
			continue
		}
		d, e := prepare(&disk.RootConfig, i+1, false)
		d.Slot = disk.Slot != nil
		if e != nil {
			return fail(e)
		}
		logical = append(logical, d)
	}
	sealCurrent := func() error {
		for _, d := range logical {
			if d.Cow != nil {
				if err := d.Cow.WaitMaterialized(ctx); err != nil {
					return err
				}
			}
		}
		if err := r.diskStorage.SealCurrentDisks(r.checkpointOwner, *r.spec.CurrentRun); err != nil {
			return err
		}
		return nil
	}
	retainOrdinary := r.spec.CurrentRun != nil && !r.spec.EnableCheckpoint
	if retainOrdinary && overlaysReady == nil {
		if err := sealCurrent(); err != nil {
			return fail(err)
		}
	}
	if f := r.spec.checkpointPlan.Following(); f != nil {
		f.Start()
	}
	// Every root/data writer now belongs to Runtime and can serve its active
	// DIFF independently. Release only preparation readers, before advertising
	// successful Launch; the directory owner and materialized lowers stay live.
	if release := r.spec.checkpointReleaseSources; release != nil {
		if err := release(); err != nil {
			return fail(fmt.Errorf("release checkpoint source readers: %w", err))
		}
		r.spec.checkpointReleaseSources = nil
	}

	ls, err := MergeLaunch(imageCfg, cfg.Launch)
	if err != nil {
		return fail(err)
	}
	_, netSpec := cfg.Network.Effective("", r.metaIP)
	ls.InitialLaunchToken = r.initialLaunchToken
	ls.Ext4Discard = discardMode
	if r.spec.Executor == executor.GVisor {
		ls.Ext4Discard = ""
		ls.SentryRootExt4 = cfg.SingleDisk()
		netSpec = sentrynet.Guest(cfg.Network)
	}
	ls.Network = netSpec
	ls.Mounts = effectiveMounts(cfg.Mounts, imageCfg.Volumes, cfg.Boot.Disks)
	projections := make([]config.MountConfig, len(ls.Mounts))
	for i, m := range ls.Mounts {
		projections[i] = config.MountConfig{Type: m.Type, Target: m.Target, Source: m.Source, Subpath: m.Subpath}
	}
	if err := cfg.ValidateMountTopology(projections); err != nil {
		return fail(err)
	}
	ls.Files = cfg.ProtoFiles()
	ls.Init = toProtoInit(cfg.Init)
	ls.Plugins, err = toProtoPlugins(cfg.Launch.Plugin)
	if err != nil {
		return fail(err)
	}
	ls.SharePID = cfg.Launch.PIDNamespace == "shared"
	ls.StopGraceSec = cfg.StopGraceSeconds()
	ls.Stdio = spec.Stdio.ProtoSpec()
	if cols, rows, ok := spec.Stdio.InitialWinsize(); ok {
		ls.Stdio.Winsize = &proto.Winsize{Cols: cols, Rows: rows}
	}
	// The new host has validated the effective projections, including OCI
	// volumes. Ask the guest to enforce the same rules after resolving aliases.
	// Reserve the old strict flag for guests that cannot distinguish a
	// previously bound slot from an ordinary disk.
	ls.DiskMountProjectionV1 = slices.ContainsFunc(cfg.Boot.Disks, func(d config.DiskConfig) bool { return d.Slot != nil && d.Binding != nil })
	resolveDiskMounts(ls.Mounts, cfg.Boot.Disks, cfg.SingleDisk())
	if _, err := config.WritePortableSandboxConfig(r.runDir, portable); err != nil {
		return fail(err)
	}
	if r.spec.Executor == executor.GVisor {
		if err := r.diskSnapshot.sentry.bind(ctx, logical, cfg, freshOverlays, NewDiskIOController(diskLimits)); err != nil {
			return fail(err)
		}
		if overlaysReady != nil {
			close(overlaysReady)
			if retainOrdinary {
				if err := sealCurrent(); err != nil {
					return fail(err)
				}
			}
		}
		if sentrynet.Enabled(cfg.Network) {
			identity := sentrynet.Identity(cfg.Network, r.spec.Network.MAC)
			if err := r.diskSnapshot.sentry.run(ctx, nil, "kuasar-network", "--kuasar-net="+identity); err != nil {
				return fail(err)
			}
			if err := sentrynet.Activate(ctx, r.spec.OnSentryNetworkReady); err != nil {
				return fail(err)
			}
		}
	}
	r.mu.Lock()
	if r.state != runtimeLaunching || ctx.Err() != nil {
		r.mu.Unlock()
		return fail(errors.Join(errors.New("launch interrupted"), ctx.Err()))
	}
	stopReadCancel()
	r.launchContext = ctx
	err = r.installLaunch(cfg, portable, spec, logical, ls)
	r.mu.Unlock()
	if err != nil {
		return fail(err)
	}
	workHeld = false
	r.workMu.Unlock()
	// Facts may precede ACK/MUX, but success cannot. A failed Guest fact must
	// also terminate the pre-ACK wait. Only a positive post-ACK budget owns a
	// timer; the default remains tied to this operation and Runtime owner.
	ackC, muxC := r.launch.LaunchAckDone(), r.launch.MUXReady()
	acked, muxed, confirming := false, false, false
	var timer *time.Timer
	var timeoutC <-chan time.Time
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	var waitErr error
wait:
	for {
		r.mu.Lock()
		// A verified terminal fact can arrive while the host is still
		// publishing the ACK/MUX barriers. Revisit it on either barrier.
		r.commitCompletedRunLocked()
		succeeded, failure := r.launchSucceeded || r.completedRun, r.launchFailure
		started := r.initialLaunchState.State == proto.InitialLaunchStarted
		r.mu.Unlock()
		if succeeded {
			launched = true
			return nil
		}
		if failure != nil {
			waitErr = failure
			break
		}
		if acked && muxed && started && !confirming {
			confirming = true
			// notifyReady retains the read-fatal gate and lock order. Its user
			// callback can block independently of commitLaunch/launchDone.
			go r.notifyInitialReady()
		}
		select {
		case <-ackC:
			acked, ackC = true, nil
			if d := cfg.AppStartDeadline(); d > 0 {
				timer = time.NewTimer(d)
				timeoutC = timer.C
			}
		case <-muxC:
			muxed, muxC = true, nil
		case <-r.initialLaunchChanged:
		case <-r.launchDone:
		case <-timeoutC:
			waitErr = fmt.Errorf("runtime initial launch timed out after %s", cfg.AppStartDeadline())
			break wait
		case <-ctx.Done():
			waitErr = errors.Join(errors.New("runtime launch interrupted"), ctx.Err())
			break wait
		case <-r.exitDone:
			waitErr = errors.Join(errors.New("runtime exited during launch"), r.exit.Err)
			break wait
		}
	}
	r.mu.Lock()
	succeeded := r.launchSucceeded || r.completedRun
	if !succeeded && r.launchFailure == nil {
		// Timer/cancel/exit and success share one linearization lock. Freeze
		// failure before Close so a queued readiness worker cannot commit.
		r.launchFailure = waitErr
	}
	r.mu.Unlock()
	if succeeded {
		launched = true
		return nil
	}
	return fail(waitErr)

}

// Keep pure disk reads and subsequent binds in the same artifact scope as the
// launch that owns them. In particular an E Bundle may be the only holder of
// its manifest layers, even when the process also has access to a Store.
func borrowLaunchDiskStorage(s LaunchSpec) (*artifact.ProcessStorage, error) {
	if s.Storage != nil && launchManifestConfig(s) == s.Storage.ManifestConfig() &&
		(s.legacyAccess == nil || s.legacyAccess.checkpointStorage == s.Storage) {
		return s.Storage.BorrowWithFetcher(launchFetcher(s)), nil
	}
	return artifact.NewProcessStorageWithLocalAccess(launchManifestConfig(s), launchKey(s), launchCodec(s), launchRequired(s), launchFetcher(s))
}

func openLaunchFile(ctx context.Context, s LaunchSpec, path string, ref manifest.Ref, locations config.RefLocations) (fetch.Stream, error) {
	// A supplied ProcessStorage is an opaque artifact-access capability: it owns
	// manifest configuration, customer key, codec, and lazy clients. Preserve
	// that configuration instead of reconstructing it from public LaunchSpec
	// fields when the caller did not explicitly override access.
	if storage := opaqueLaunchStorage(s); storage != nil {
		return storage.OpenStreamWithLocations(ctx, path, ref, locations)
	}
	if s.Storage != nil && launchManifestConfig(s) == s.Storage.ManifestConfig() &&
		(s.legacyAccess == nil || s.legacyAccess.checkpointStorage == s.Storage) {
		return s.Storage.BorrowWithFetcher(launchFetcher(s)).OpenStreamWithLocations(ctx, path, ref, locations)
	}
	return artifact.OpenFileWithLocations(ctx, path, ref, launchManifestConfig(s), launchKey(s), launchFetcher(s), locations, launchCodec(s), launchRequired(s))
}

func launchManifestConfig(s LaunchSpec) *config.ManifestConfig {
	if s.legacyAccess != nil && s.legacyAccess.ManifestCfg != nil {
		return s.legacyAccess.ManifestCfg
	}
	if s.ManifestConfig != nil {
		return s.ManifestConfig
	}
	return s.Storage.ManifestConfig()
}

func opaqueLaunchStorage(s LaunchSpec) *artifact.ProcessStorage {
	if s.legacyAccess == nil && s.Storage != nil && s.ManifestConfig == nil && s.Fetcher == nil && s.Credentials == nil {
		return s.Storage
	}
	return nil
}

func launchFetcher(s LaunchSpec) fetch.Fetcher {
	if s.legacyAccess != nil && s.legacyAccess.Fetcher != nil {
		return s.legacyAccess.Fetcher
	}
	if s.Fetcher != nil {
		return s.Fetcher
	}
	if s.Storage != nil {
		return s.Storage.Fetcher()
	}
	return nil
}

func Start(ctx context.Context, spec SandboxSpec) (*Runtime, error) {
	proof := spec.Launch.sourceProof
	if prepared := spec.Runtime.preparedHost; prepared != nil && prepared.sourceProof != nil {
		proof = prepared.sourceProof
	}
	if proof != nil {
		if err := proof.validate(spec.Launch); err != nil {
			return nil, err
		}
	}

	r, err := StartRuntime(ctx, spec.Runtime)
	if err != nil {
		return nil, err
	}
	if err := r.Launch(ctx, spec.Launch); err != nil {
		_ = r.Close()
		return nil, err
	}
	return r, nil
}

// start retains the private identity-handoff test adapter. Production Run uses
// the same public Start -> StartRuntime -> Launch path as other callers.
func start(ctx context.Context, spec SandboxSpec, prepared *preparedHostIdentity) (*Runtime, error) {
	spec.Runtime.preparedHost = prepared
	return Start(ctx, spec)
}
func (r *Runtime) State() string { r.mu.Lock(); defer r.mu.Unlock(); return r.state.String() }
func (r *Runtime) Wait(ctx context.Context) (ExitResult, error) {
	select {
	case <-r.exitDone:
		return r.exit, nil
	default:
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-r.exitDone:
		return r.exit, nil
	case <-ctx.Done():
		return ExitResult{}, ctx.Err()
	}
}
func (r *Runtime) markExiting() {
	r.mu.Lock()
	if r.state != runtimeClosed {
		r.state = runtimeClosing
	}
	r.mu.Unlock()
}
func (r *Runtime) stopForExit() {
	r.mu.Lock()
	if r.state != runtimeClosed {
		r.state = runtimeClosing
	}
	r.mu.Unlock()
	if r.cancelLife != nil {
		r.cancelLife(context.Canceled)
	}
}
func (r *Runtime) finishExit(x ExitResult) {
	r.cleanupOnce.Do(func() {
		r.stopForExit()
		r.opsWG.Wait()
		err := r.cleanupResources()
		r.mu.Lock()
		save := r.memorySave
		r.mu.Unlock()
		if save != nil {
			err = errors.Join(err, save.retire())
			if err == nil {
				x.Code = 0
			}
		}
		r.mu.Lock()
		x.Err = errors.Join(x.Err, r.launchFailure, r.environmentExitErrorLocked(), err)
		if x.Err != nil {
			x.Code = -1
		}
		r.exit = x
		r.state = runtimeClosed
		r.mu.Unlock()
		close(r.exitDone)
	})
}
func (r *Runtime) requestClose() {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		closed := r.state == runtimeClosed
		if !closed {
			r.state = runtimeClosing
		}
		r.mu.Unlock()
		if closed {
			return
		}
		if r.engineStarted {
			r.signals <- syscall.SIGTERM
		} else {
			r.finishExit(ExitResult{})
		}
	})
}
func (r *Runtime) Close() error {
	r.markPhysicalRetirement()
	r.requestClose()
	<-r.exitDone
	return r.exit.Err
}
func (r *Runtime) cleanup() {
	if r.cancelLife != nil {
		r.cancelLife(context.Canceled)
	}
	_ = r.cleanupResources()
}
func (r *Runtime) cleanupResources() (retErr error) {
	r.workMu.Lock()
	defer r.workMu.Unlock()
	r.mu.Lock()
	committed := r.memorySave
	r.mu.Unlock()
	if committed != nil && committed.ownershipDone != nil {
		// Startup retries still need the source, storage and exact Runtime
		// account. Cleanup may proceed only after the Holder owns the source.
		<-committed.ownershipDone
	}
	retErr = errors.Join(retErr, r.releaseCheckpointProducer())
	follower := r.spec.checkpointPlan.Following()
	if follower != nil {
		follower.Stop()
	}
	if r.checkpointMaintenanceClose != nil {
		retErr = errors.Join(retErr, r.checkpointMaintenanceClose())
	}
	retErr = errors.Join(retErr, r.checkpointMaintenance.Close())
	if r.stopSignals != nil {
		r.stopSignals()
	}
	if r.cancelLife != nil {
		r.cancelLife(context.Canceled)
	}
	for i := len(r.disks) - 1; i >= 0; i-- {
		d := r.disks[i]
		if d.cow != nil {
			retErr = errors.Join(retErr, d.cow.Close())
		}
		if d.base != nil {
			retErr = errors.Join(retErr, d.base.Close())
		}
		if d.reader != nil {
			retErr = errors.Join(retErr, d.reader.Close())
		}
		if d.ownedDiff {
			_ = os.Remove(d.diffPath)
		}
	}
	if r.checkpointOwner != nil {
		retErr = errors.Join(retErr, r.checkpointOwner.Close())
	}
	if r.checkpointCleanup != nil {
		retErr = errors.Join(retErr, r.checkpointCleanup())
	} else if follower != nil {
		// Run prepares the follower outside Launch. Its deferred Close waits
		// for physical teardown, but the next resume can start at retirement.
		// Release the claim and directory lock now that the disks are closed.
		retErr = errors.Join(retErr, follower.Close())
	}
	// Automatic diffs are the only reason an otherwise-empty baseDir may have
	// been created. Preserve retained files by using non-recursive Remove.
	if r.baseDir != "" {
		_ = os.Remove(r.baseDir)
	}
	if r.cacheStop != nil {
		r.cacheStop()
		r.cacheStop = nil
	}
	if r.cache != nil {
		retErr = errors.Join(retErr, r.cache.Close())
	}
	if r.diskStorage != nil {
		retErr = errors.Join(retErr, r.diskStorage.Close())
	}
	if r.ownStorage {
		storage := r.ownedStorage
		if storage == nil {
			storage = r.storage
		}
		retErr = errors.Join(retErr, storage.Close())
	}
	r.mu.Lock()
	failedLive := r.ownLiveOwner && !r.launchSucceeded
	r.mu.Unlock()
	if failedLive && r.liveOwner != nil {
		retErr = errors.Join(retErr, r.liveOwner.Close())
	}

	r.mu.Lock()
	save := r.memorySave
	r.mu.Unlock()
	releasePhysical := func() error {
		var err error
		if save != nil {
			if save.chExited != nil {
				<-save.chExited
			}
			if save.physicalCleanup != nil {
				err = save.physicalCleanup()
			}
			// Independent Holder ownership was established before cleanup.
			// Close the launcher copy before releasing this exact R.
			err = errors.Join(err, closeFrozenSource(save.file))
		}
		if err != nil {
			return err
		}
		if r.hooks != nil {
			r.hooks.Release("runtime physical cleanup")
		}
		if r.cgroup != nil {
			if err := r.cgroup.Cleanup(); err != nil && r.logf != nil {
				r.logf("cgroup cleanup: %v", err)
			}
		}
		return nil
	}
	if save != nil {
		go func() { save.cleanupErr = releasePhysical(); close(save.cleanupDone) }()
	} else {
		retErr = errors.Join(retErr, releasePhysical())
	}

	if r.tapFile != nil {
		_ = r.tapFile.Close()
	}
	if r.netnsFile != nil {
		_ = r.netnsFile.Close()
	}
	if r.identity != nil {
		retErr = errors.Join(retErr, r.identity.RemoveRunDir(), r.identity.Close())
	}
	return retErr
}

func runtimeSpecFromConfig(c *config.SandboxConfig, disks []RuntimeDiskSpec) RuntimeSpec {
	return RuntimeSpec{Kernel: c.Boot.Kernel, Bundle: c.Boot.Runtime, Cmdline: c.Boot.Cmdline, Resources: c.Resources, Timeouts: c.Timeouts, Usage: c.Usage, Disks: disks, Network: NetworkDeviceSpec{TAP: c.Network.TAP, MAC: c.Network.MAC, TapFD: c.Network.TapFD}}
}

// LaunchSpecFromConfig preserves every workload field in the configuration ABI.
func LaunchSpecFromConfig(c *config.SandboxConfig) LaunchSpec {
	return LaunchSpec{Root: c.Boot.Root, Disks: c.Boot.Disks, Process: c.Launch, Mounts: c.Mounts, Files: c.Files, EphemeralFiles: c.EphemeralFiles, Init: c.Init, Metadata: c.Metadata, Network: GuestNetworkSpec{IP: c.Network.IP, MTU: c.Network.MTU, Nexthop: c.Network.Nexthop, Hostname: c.Network.Hostname, Interface: c.Network.Interface}}
}

func (r *Runtime) requireRunning() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state != runtimeRunning {
		return fmt.Errorf("operation requires running workload (state %s)", r.state)
	}
	return nil
}

// RunLifecycle is the integration point for snapshot reconstruction. The
// reconstruction stack and all its defers stay owned by the returned Runtime;
// success waits for the existing restore ACK/MUX barrier, never runtime_ready.
func RunLifecycle(ctx context.Context, run func(context.Context) (int, error)) (*Runtime, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	life, cancel := context.WithCancelCause(context.Background())
	signals := make(chan os.Signal, 4)
	engineCtx, stop := newRunSignalContext(life, signals, nil)
	r := &Runtime{state: runtimeStarting, lifeCtx: engineCtx, cancelLife: cancel, signals: signals, stopSignals: stop, engineStarted: true, exitDone: make(chan struct{}), readyDone: make(chan struct{})}
	engineCtx = context.WithValue(engineCtx, runtimeOwnerKey{}, r)
	go func() { code, err := run(engineCtx); r.finishExit(ExitResult{Code: code, Err: err}) }()
	select {
	case <-r.readyDone:
		r.mu.Lock()
		err := ctx.Err()
		running := r.state == runtimeRunning
		r.mu.Unlock()
		if err != nil || !running {
			_ = r.Close()
			return nil, errors.Join(errors.New("restore interrupted"), err)
		}
		return r, nil
	case <-ctx.Done():
		closeRuntimeDuringStartup(ctx, r)
		return nil, ctx.Err()
	case <-r.exitDone:
		return nil, errors.Join(errors.New("restore exited before readiness"), r.exit.Err)
	}
}

func closeRuntimeDuringStartup(ctx context.Context, r *Runtime) {
	if r == nil {
		return
	}
	r.markPhysicalRetirement()
	r.requestClose() // first shutdown request to the runtime's private stream
	outer := runSignalsFromContext(ctx)
	if outer == nil {
		<-r.exitDone
		return
	}
	// The signal which cancelled ctx is already represented by requestClose.
	// Consume that retained first signal, then forward later signals so the
	// private lifecycle preserves the normal second-signal SIGKILL escalation.
	select {
	case <-outer:
	default:
	}
	for {
		select {
		case <-r.exitDone:
			return
		case sig := <-outer:
			if sig != nil {
				r.signals <- sig
			}
		}
	}
}

type runtimeOwnerKey struct{}

// Stats is valid for a base runtime as well as a launched workload.
func (r *Runtime) Stats(ctx context.Context) (*ctl.ResourceStats, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.Lock()
	fn := r.stats
	live := r.state >= runtimeReady && r.state < runtimeClosing
	if live && fn != nil {
		r.opsWG.Add(1)
	}
	r.mu.Unlock()
	if !live || fn == nil {
		return nil, errors.New("runtime stats unavailable")
	}
	defer r.opsWG.Done()
	resp, err := fn()
	return resp.ResourceStats, err
}

// Snapshot captures memory and disks using the same operation as ctl.sock.
// A destroy-mode result completes its required retirement continuation. A
// frozen checkpoint can still own a background save; executable adapters keep
// the process alive with WaitMemorySave after observing Runtime.Wait.
type SnapshotRequest struct {
	OutputDir  string
	Mode       string
	Resume     bool
	DropCaches *bool
	MergeRef   *bool
}
type ExportRequest struct {
	OutputDir, Mode, DiskName string
	Resume                    bool
}
type CheckpointCreateRequest struct {
	ID       string
	Snapshot bool
	DiskName string
	// Deprecated: checkpoint capture rejects a non-empty mode. Select the format at publication.
	Mode                        string
	Resume                      bool
	DropCaches, MergeRef        *bool
	NoWaitForPreviousMemorySave bool
	HostRetirement              *ctl.HostRetirementPermit
}

func (r *Runtime) Snapshot(ctx context.Context, req SnapshotRequest) (ctl.Response, error) {
	return r.capture(ctx, ctl.Request{Type: ctl.TypeSnapshotRequest, OutDir: req.OutputDir, Mode: req.Mode, ResumeAfter: req.Resume, DropCaches: req.DropCaches, MergeRef: req.MergeRef}, false)
}
func (r *Runtime) Export(ctx context.Context, req ExportRequest) (ctl.Response, error) {
	return r.capture(ctx, ctl.Request{Type: ctl.TypeExportRequest, OutDir: req.OutputDir, Mode: req.Mode, ResumeAfter: req.Resume, DiskName: req.DiskName}, true)
}
func (r *Runtime) CheckpointCreate(ctx context.Context, req CheckpointCreateRequest) (ctl.Response, error) {
	kind := ctl.TypeCheckpointExportRequest
	if req.Snapshot {
		kind = ctl.TypeCheckpointSnapshotRequest
	}
	return r.capture(ctx, ctl.Request{Type: kind, CheckpointID: req.ID, DiskName: req.DiskName, Mode: req.Mode, ResumeAfter: req.Resume, DropCaches: req.DropCaches, MergeRef: req.MergeRef, NoWaitForPreviousMemorySave: req.NoWaitForPreviousMemorySave, HostRetirement: req.HostRetirement}, !req.Snapshot)
}
func (r *Runtime) capture(ctx context.Context, req ctl.Request, export bool) (ctl.Response, error) {
	if err := ctl.ValidateCaptureRequest(req); err != nil {
		return ctl.Response{}, err
	}
	if err := ctx.Err(); err != nil {
		return ctl.Response{}, err
	}
	if err := r.beginOperation(); err != nil {
		return ctl.Response{}, err
	}
	done := sync.OnceFunc(r.opsWG.Done)
	defer done()
	r.mu.Lock()
	fn := r.snapshot
	if export {
		fn = r.export
	}
	r.mu.Unlock()
	if fn == nil {
		return ctl.Response{}, errors.New("capture unavailable")
	}
	resp, err := fn(ctx, req)
	if resp.BeforeWrite != nil {
		before := resp.BeforeWrite
		resp.BeforeWrite = nil
		done()
		err = errors.Join(err, before())
	}
	if resp.AfterWrite != nil {
		after := resp.AfterWrite
		resp.AfterWrite = nil
		after()
	}
	return resp, err
}

// Exec opens a guest MUX session. The caller owns the returned connection and
// must close it; capture and Runtime.Close also terminate outstanding sessions.
func (r *Runtime) Exec(ctx context.Context, spec proto.ExecSpec) (net.Conn, proto.StdioSpec, error) {
	if err := ctx.Err(); err != nil {
		return nil, proto.StdioSpec{}, err
	}
	if err := r.beginOperation(); err != nil {
		return nil, proto.StdioSpec{}, err
	}
	defer r.opsWG.Done()
	r.mu.Lock()
	fn := r.execSession
	r.mu.Unlock()
	if fn == nil {
		return nil, proto.StdioSpec{}, errors.New("exec unavailable")
	}
	return fn(ctx, &spec)
}

func launchCodec(s LaunchSpec) tarstream.Codec {
	if s.legacyAccess != nil {
		return s.legacyAccess.LocalCodec
	}
	return s.Storage.LocalCodec()
}
func launchKey(s LaunchSpec) ingest.CustomerKeyFunc {
	if s.legacyAccess != nil && s.legacyAccess.CustomerKeyFn != nil {
		return s.legacyAccess.CustomerKeyFn
	}
	if s.Storage != nil {
		return s.Storage.CustomerKeyFunc()
	}
	return nil
}
func launchRequired(s LaunchSpec) bool {
	if s.legacyAccess != nil && s.legacyAccess.LocalRequired {
		return true
	}
	return s.Storage != nil && s.Storage.LocalRequired()
}

func (r *Runtime) beginOperation() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state != runtimeRunning {
		return fmt.Errorf("operation requires running workload (state %s)", r.state)
	}
	r.opsWG.Add(1)
	return nil
}

// commitLaunch is the running-state linearization point, after the Guest's
// launch ACK/MUX and confirmed started fact. Close/exit and operation
// cancellation are checked together.
func (r *Runtime) commitLaunch() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.launchSucceeded {
		return true
	}
	if r.state != runtimeLaunching || r.launchContext == nil || r.launchContext.Err() != nil ||
		r.lifeCtx.Err() != nil || r.launchFailure != nil ||
		r.initialLaunchState.Token != r.initialLaunchToken || r.initialLaunchToken == "" ||
		r.initialLaunchState.State != proto.InitialLaunchStarted {
		return false
	}
	select {
	case <-r.launch.LaunchAckDone():
	default:
		return false
	}
	select {
	case <-r.launch.MUXReady():
	default:
		return false
	}
	r.launchSucceeded = true
	r.state = runtimeRunning
	close(r.launchDone)
	return true
}

// observeInitialLaunch is shared by app_started and verified Pong. The bounded
// channel only wakes the Launch owner; the authoritative snapshot is under mu.
// Terminal/protocol failure wins over any later started observation until commit.
func (r *Runtime) observeInitialLaunch(fact proto.InitialLaunchState) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state != runtimeLaunching || fact.Token != r.initialLaunchToken || fact.Token == "" || r.launchFailure != nil {
		return
	}
	switch fact.State {
	case proto.InitialLaunchPending:
		return
	case proto.InitialLaunchStarted:
		if fact.PID <= 0 {
			r.launchFailure = errors.New("guest initial launch has invalid started PID")
		} else if r.initialLaunchState.State == proto.InitialLaunchExited {
			// A previously observed terminal fact is monotonic; an older
			// started notification must not restore eligibility for ready.
			if r.initialLaunchState.PID != fact.PID {
				r.launchFailure = errors.New("guest initial launch has contradictory started PID")
			}
		} else {
			r.initialLaunchState = fact
		}
	case proto.InitialLaunchFailed:
		r.launchFailure = fmt.Errorf("guest initial launch failed: %s", fact.Error)
	case proto.InitialLaunchExited:
		// The public SDK Launch promises a running Runtime and must still
		// reject terminal facts before its commit. Standalone Run, however,
		// owns the entire command lifetime. A short command may complete
		// before the best-effort app_started exchange/Pong confirms it.
		// The Guest retains its actual started PID in the terminal fact.
		if r.eligibleSuccessfulRunExitLocked(fact) {
			r.initialLaunchState = fact
			// A terminal report and a verified Pong can beat host-side
			// publication of the ACK/MUX handoff. Preserve the fact without
			// committing success or readiness until the barriers are open.
			r.commitCompletedRunLocked()
		} else {
			r.launchFailure = fmt.Errorf("guest terminated during initial launch: code %d", fact.Code)
		}
	default:
		r.launchFailure = fmt.Errorf("guest initial launch has invalid state %q", fact.State)
	}
	select {
	case r.initialLaunchChanged <- struct{}{}:
	default:
	}
}

// eligibleSuccessfulRunExitLocked validates the Guest's terminal proof
// independently of publication of the host ACK/MUX barriers.
func (r *Runtime) eligibleSuccessfulRunExitLocked(fact proto.InitialLaunchState) bool {
	if r.state != runtimeLaunching || r.launchFailure != nil ||
		fact.Token == "" || fact.Token != r.initialLaunchToken || fact.State != proto.InitialLaunchExited ||
		!r.spec.acceptCompletedRun || r.environmentActive || fact.PID <= 0 ||
		fact.Code != 0 || fact.Error != "" ||
		(r.initialLaunchState.PID != 0 && r.initialLaunchState.PID != fact.PID) ||
		r.launchContext == nil || r.launchContext.Err() != nil || r.lifeCtx.Err() != nil ||
		r.launch == nil {
		return false
	}
	return true
}

// commitCompletedRunLocked admits only a proven completed standalone command
// after both host barriers. It never waives physical exit or cleanup errors.
func (r *Runtime) commitCompletedRunLocked() bool {
	if r.completedRun {
		return true
	}
	if !r.eligibleSuccessfulRunExitLocked(r.initialLaunchState) {
		return false
	}
	select {
	case <-r.launch.LaunchAckDone():
	default:
		return false
	}
	select {
	case <-r.launch.MUXReady():
	default:
		return false
	}
	r.completedRun = true
	r.state = runtimeClosing // never publish a transient ready/running state
	close(r.launchDone)
	return true
}

type runtimeConsoleWriter struct {
	owner *Runtime
	dst   io.Writer
	tty   io.Writer
}

func (w runtimeConsoleWriter) Write(p []byte) (int, error) {
	if w.owner.consoleTTY.Load() {
		return w.tty.Write(p)
	}
	return w.dst.Write(p)
}
