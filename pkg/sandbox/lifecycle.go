package sandbox

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestbundle "github.com/kuasar-sandbox/accelerator/pkg/manifest/bundle"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/ingest"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/internal/diskpolicy"
	"github.com/kuasar-sandbox/sandboxer/internal/executor"
	"github.com/kuasar-sandbox/sandboxer/internal/readretry"
	"github.com/kuasar-sandbox/sandboxer/internal/runtimebundle"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/chapi"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/guestlink"
	"github.com/kuasar-sandbox/sandboxer/pkg/internal/gvisorstate"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
	"github.com/kuasar-sandbox/sandboxer/pkg/resctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/stdio"
	"github.com/kuasar-sandbox/sandboxer/pkg/usage"
	"github.com/kuasar-sandbox/sandboxer/pkg/vhost"
	"golang.org/x/sys/unix"
)

// RunOptions controls a single sandbox-ctl run invocation.
type RunOptions struct {
	sentry              *sentryProcess
	Executor            string
	throttle            *throttleDrain
	HolderExecutable    string // installed sandbox-ctl; resolved before a frozen capture
	RunID               string // exact execution identity, independent of retained disks
	runtime             *Runtime
	captureAttempt      *captureAttempt
	memoryAsyncDisabled bool
	memoryLayout        snapshot.MemoryLayout
	memoryLogf          func(string, ...any)
	captureMemory       func(context.Context) (*memory.CaptureView, error)
	EnableCheckpoint    bool
	// Deprecated: only selects automatic Live reception (including BindDisk). New checkpoints use local.
	CheckpointMode           string
	LiveFrom                 []live.Input
	LiveFiles                map[int]*os.File
	LiveRefs                 []string // Complete inventory from the same Live publication.
	CurrentRun               *artifact.CurrentRun
	checkpointPlan           *CheckpointDiskPlan
	checkpointStorage        *artifact.ProcessStorage
	checkpointOwner          *diffstore.DirectoryOwner
	checkpointReleaseSources func() error
	namedCheckpoint          bool
	checkpointDir            string // runtime-owned checkpoint provenance; never serialized
	usageSampler             *usage.Sampler
	Cfg                      *config.SandboxConfig
	// PortableConfig is the source baseline for cold derivation. nil selects
	// projection from an explicit cold config; non-nil requires SourceBinding.
	// Launch clones a source baseline into C0 with the target boot identities.
	PortableConfig *config.PortableSandboxConfig
	SourceBinding  *RunSourceBinding
	MemoryBinding  *MemorySourceBinding
	// Storage is an optional caller-owned artifact capability. When supplied it
	// owns manifest configuration, keys and local crypto policy. Fetcher may
	// still scope the base graph to a Bundle without replacing the template Store.
	Storage       *artifact.ProcessStorage
	ManifestCfg   *config.ManifestConfig // for manifest:// resolution; may be nil if all file://
	Fetcher       fetch.Fetcher          // lazily network-backed; caller owns its lifetime
	BundleReader  *manifestbundle.Reader // non-nil while restoring a local root Bundle
	BundleFetcher *manifestbundle.ManifestFetcher
	RefLocations  config.RefLocations    // trusted logical location -> host directory mappings
	SandboxID     string                 // generated if empty
	PathID        string                 // run/base-root directory leaf; defaults to SandboxID
	CHBinary      string                 // path to bin/cloud-hypervisor
	RuntimeRoot   string                 // tmpfs run root (sockets / snap staging); "/run/sandbox" by default
	BaseRoot      string                 // on-disk base root (overlay diff); "/var/lib/sandbox" by default
	StatsJSONPath string                 // if set, write vhost stats as JSON to this path on shutdown
	StatsInterval time.Duration          // if > 0, periodically log lazy-load stats; 0 = off
	StdioMode     stdio.Mode             // CH process stdio wiring; see pkg/stdio
	CustomerKeyFn ingest.CustomerKeyFunc // process-fixed customer key resolver
	LocalCodec    tarstream.Codec        // nil when crypto.local=off
	LocalRequired bool                   // reject plaintext local artifacts and active diffs

	// PingFatalThreshold: after this many consecutive ping failures
	// the host SIGTERMs CH so cmd.Wait() returns. 0 = disabled
	// (default — wait for the user's signal). With the default 1 s
	// ping interval, 30 ≈ 30 s of unreachability. See pinger.go.
	PingFatalThreshold int

	// Forwards are parsed `--connect` port-forward directives (forward.go).
	// Each opens a host-local listener whose connections are spliced to a
	// guest-side target. Empty → no port forwarding.
	Forwards []ForwardSpec

	// NotifyReadiness receives the one-shot startup milestones for this run.
	// nil preserves the historical behavior exactly.
	NotifyReadiness ReadinessNotify
	// OnSentryNetworkReady runs once for an external Sentry NIC after netstack
	// is configured, before guest launch/restore. The port owner can enable the
	// current attachment here. Return an error to abort and clean up the target.
	// The caller still owns port reconciliation, release and publication.
	OnSentryNetworkReady func(context.Context) error
}

// RunSourceBinding is the non-serializable provenance needed to resolve the
// reserved self value and later materialize it when export builds C1. It never
// enters sandbox.runtime.cfg.
type RunSourceBinding struct {
	Checkpoint   *sandboxfile.Checkpoint // validated local disk layout, never serialized
	SandboxRef   string                  // canonical identity of the current E
	RuntimeRef   string                  // host-resolvable ref for that E
	RelativeDir  string                  // trusted directory for unlocated basename dependencies
	BundleSource *BundleSourceBinding
}

// MemorySourceBinding is restore-only, non-serializable lookup/provenance for
// the current S. Disk state is intentionally absent: it belongs to C0/E.
type MemorySourceBinding struct {
	SnapshotRef  string
	RuntimeRef   string
	RelativeDir  string
	FromRefs     []string
	BundleSource *BundleSourceBinding
}

// BundleSourceBinding keeps physical Bundle lookup separate from logical
// manifest:// references and never enters sandbox.runtime.cfg or snapshot.cfg.
type BundleSourceBinding struct {
	RootRef  string
	RootPath string
	Refs     []string
	// Reader and Fetcher are a paired, runtime-only selector owned by the
	// stream that opened RootPath. Keeping them on each binding preserves
	// independent Sandbox E and Snapshot S provenance after restore.
	Reader  *manifestbundle.Reader
	Fetcher *manifestbundle.ManifestFetcher
}

// Run executes one sandbox lifecycle: prepare backends + launch server,
// spawn CH, wait for exit, cleanup. Returns CH's exit code or an error
// if setup failed.
// Workload preflight still precedes VM startup. Start/Launch reuse its sealed
// metadata only for the same inputs and validate the live backends on open.
func Run(ctx context.Context, opts RunOptions) (code int, retErr error) {
	mode, err := NormalizeCheckpointMode(opts.EnableCheckpoint, opts.CheckpointMode)
	if err != nil {
		return -1, err
	}
	if err := ValidateCheckpointCapacity(opts.Cfg, opts.EnableCheckpoint); err != nil {
		return -1, err
	}
	if len(opts.LiveFrom) > 0 && !opts.EnableCheckpoint {
		return -1, errors.New("Live sources require enable-checkpoint")
	}
	if opts.Cfg == nil {
		return -1, fmt.Errorf("RunOptions.Cfg is nil")
	}
	opts.Executor, err = executor.Cold(opts.Executor)
	if err != nil {
		return -1, err
	}
	if opts.Executor == executor.GVisor {
		ctx = diskpolicy.WithOpaque(ctx)
		if err := ValidateSentryLaunch(opts.Cfg, opts.Forwards); err != nil {
			return -1, err
		}
		if len(opts.LiveFrom) > 0 {
			return -1, errors.New("gvisor does not support Live")
		}
	}
	if opts.Storage != nil {
		opts.ManifestCfg = opts.Storage.ManifestConfig()
		opts.CustomerKeyFn = opts.Storage.CustomerKeyFunc()
		opts.LocalCodec = opts.Storage.LocalCodec()
		opts.LocalRequired = opts.Storage.LocalRequired()
	}
	if opts.LocalRequired && opts.LocalCodec == nil {
		return -1, fmt.Errorf("RunOptions.LocalRequired requires LocalCodec")
	}
	if opts.LocalCodec != nil && opts.CustomerKeyFn == nil {
		return -1, fmt.Errorf("RunOptions.LocalCodec requires CustomerKeyFn")
	}
	if opts.SandboxID == "" {
		opts.SandboxID = generateSandboxID()
	}
	if err := validateSandboxID(opts.SandboxID); err != nil {
		return -1, err
	}
	pathID, err := ResolvePathID(opts.SandboxID, opts.PathID)
	if err != nil {
		return -1, err
	}
	opts.PathID = pathID
	if opts.RuntimeRoot == "" {
		opts.RuntimeRoot = "/run/sandbox"
	}
	if opts.BaseRoot == "" {
		opts.BaseRoot = DefaultBaseRoot
	}
	if opts.CHBinary == "" {
		opts.CHBinary = "cloud-hypervisor"
	}

	storage, err := borrowRunStorage(opts)
	if err != nil {
		return -1, err
	}
	defer storage.Close()
	if len(opts.LiveFrom) > 0 {
		if storage.LiveOwner() != nil {
			return -1, errors.New("Live sources already have a receiving owner")
		}
		owner, err := storage.NewLiveOwner(context.Background(), artifact.LiveOptions{Directory: filepath.Join(DefaultBaseDir(opts.BaseRoot, opts.PathID), "checkpoint"), Owner: opts.SandboxID, Mode: mode, EnableCheckpoint: opts.EnableCheckpoint, Inputs: opts.LiveFrom, Files: opts.LiveFiles, Refs: opts.LiveRefs, RequiredRefs: artifact.KnownLiveRefs(opts.Cfg), Executable: opts.HolderExecutable})
		if err != nil {
			return -1, err
		}
		defer owner.Close()
		storage = storage.WithLiveOwner(owner)
		opts.Storage = storage
	}
	if opts.Fetcher == nil {
		opts.Fetcher = storage.Fetcher()
	}
	opts.CustomerKeyFn = storage.CustomerKeyFunc()
	opts.checkpointStorage = storage
	var checkpointRelease func() error
	opts, checkpointRelease, err = prepareColdCheckpoint(ctx, opts)
	if err != nil {
		return -1, err
	}
	defer func() { retErr = errors.Join(retErr, checkpointRelease()) }()
	var diffCustomerKey [32]byte
	if opts.LocalCodec != nil {
		var err error
		diffCustomerKey, err = opts.CustomerKeyFn()
		if err != nil {
			return -1, fmt.Errorf("diff customer key: %w", err)
		}
		defer clear(diffCustomerKey[:])
	}
	// tap-name mode: CH opens the host tap, so verify it exists now.
	// tapfd mode: the fd comes from the provider handoff below (no host tap
	// to verify here).
	if opts.Cfg.Network.TAP != "" {
		if err := VerifyTAP(opts.Cfg.Network.TAP); err != nil {
			return -1, err
		}
	}
	fileOpener := FileStreamOpener(func(ctx context.Context, path string, ref manifest.Ref) (fetch.Stream, error) {
		opened, err := storage.BorrowWithFetcher(opts.Fetcher).OpenStreamWithLocations(ctx, path, ref, opts.RefLocations)
		if err != nil {
			return nil, err
		}
		return opened, nil
	})
	var c0 *config.PortableSandboxConfig
	legacyPortableBoot := opts.PortableConfig != nil
	if opts.PortableConfig != nil {
		if opts.SourceBinding == nil {
			return -1, errors.New("portable run requires RunSourceBinding")
		}
		if _, err := manifest.ParseRef(opts.SourceBinding.SandboxRef); err != nil {
			return -1, fmt.Errorf("Sandbox source identity: %w", err)
		}
		var err error
		c0, err = opts.PortableConfig.Clone()
		if err != nil {
			return -1, err
		}
		if err := bindRuntimeDiskGraph(opts.Cfg, c0, opts.SourceBinding); err != nil {
			return -1, fmt.Errorf("Sandbox source binding: %w", err)
		}
	}
	if opts.SourceBinding == nil && opts.PortableConfig == nil {
		if err := config.ValidateMountPaths(opts.Cfg.Mounts); err != nil {
			return -1, err
		}
	}
	if err := config.ForExecutor(opts.Executor).ValidateCold(opts.Cfg); err != nil {
		return -1, fmt.Errorf("config: %w", err)
	}
	if err := canonicalizeConfiguredTarRefsWithOpener(ctx, opts.Cfg, opts.RefLocations, opts.LocalCodec, opts.LocalRequired, fileOpener); err != nil {
		return -1, fmt.Errorf("portable disk refs: %w", err)
	}
	needsManifest := needsManifestFetcher(opts.Cfg)
	if needsManifest {
		if opts.Fetcher == nil {
			return -1, fmt.Errorf("manifest:// disk requires --manifest-config or MANIFEST_CONFIG")
		}
		// The CLI's resolver is memoized. Resolve the key before controller,
		// cgroup, or run-directory side effects while leaving network clients
		// lazy until the first actual manifest open.
		if opts.CustomerKeyFn != nil {
			if _, err := opts.CustomerKeyFn(); err != nil {
				return -1, fmt.Errorf("manifest customer key: %w", err)
			}
		}
	}
	baseDir := DefaultBaseDir(opts.BaseRoot, pathID)
	if (opts.EnableCheckpoint || opts.CurrentRun != nil) && opts.checkpointPlan == nil {
		opts.checkpointPlan, err = PrepareCheckpointDiskPlan(opts.Cfg, nil, filepath.Join(baseDir, "checkpoint"), nil)
		if opts.checkpointPlan != nil {
			opts.checkpointPlan.Ordinary = !opts.EnableCheckpoint
		}
		if err != nil {
			return -1, err
		}
	}
	preparation, err := preflightColdArtifacts(ctx, opts.Cfg, opts.Fetcher, opts.RefLocations,
		baseDir, opts.SandboxID, opts.LocalCodec, diffCustomerKey, opts.LocalRequired, fileOpener, storage.BorrowWithFetcher(opts.Fetcher), opts.checkpointPlan)
	if err != nil {
		return -1, err
	}
	if !legacyPortableBoot {
		if err := MaterializeImageDefaults(opts.Cfg, preparation.imageDefaults); err != nil {
			return -1, fmt.Errorf("materialize image defaults: %w", err)
		}
		if err := config.ForExecutor(opts.Executor).ValidateCold(opts.Cfg); err != nil {
			return -1, fmt.Errorf("materialized config: %w", err)
		}
	}
	if liveOwner := storage.LiveOwner(); liveOwner != nil {
		if err := liveOwner.Seal(ctx, opts.RuntimeRoot); err != nil {
			return -1, err
		}
	}
	// Resolve the target components once before VM startup. Source cold keeps
	// its disk/workload baseline; Launch derives C0 with these host identities.
	var hostIdentity preparedHostIdentity
	if opts.Executor == executor.GVisor && legacyPortableBoot {
		hostIdentity, err = prepareSentryHost(opts.Cfg, c0.Boot.Kernel, c0.Boot.Runtime)
	} else {
		hostIdentity, err = prepareColdHostIdentity(opts.Cfg)
	}
	if err != nil {
		return -1, err
	}
	hostIdentity.sourceCold = legacyPortableBoot
	if !legacyPortableBoot {
		c0, err = config.ProjectPortableCold(opts.Cfg, hostIdentity.projection)
		if err != nil {
			return -1, fmt.Errorf("project portable C0: %w", err)
		}
	}

	launch := LaunchSpecFromConfig(opts.Cfg)
	launch.legacyAccess = &opts
	launch.Storage = storage
	launch.ManifestConfig = opts.ManifestCfg
	launch.Fetcher = opts.Fetcher
	launch.BundleReader = opts.BundleReader
	launch.BundleFetcher = opts.BundleFetcher
	launch.RefLocations = opts.RefLocations
	launch.SourceBinding = opts.SourceBinding
	launch.PortableConfig = c0
	launch.Stdio = opts.StdioMode
	launch.Forwards = opts.Forwards
	shapeCfg, err := cloneSDKConfig(opts.Cfg)
	if err != nil {
		return -1, err
	}
	var checkpointSizes []int64
	if f := opts.checkpointPlan.Following(); f != nil {
		checkpointSizes = make([]int64, 1+len(shapeCfg.Boot.Disks))
		for i, binding := range opts.checkpointPlan.Disks {
			if binding.DiffID == "" {
				continue
			}
			member, err := f.group.DiskByID(binding.DiffID)
			if err != nil {
				return -1, err
			}
			checkpointSizes[i] = member.Info.LogicalSize
		}
	}
	shape, err := deriveBoundRuntimeSpec(ctx, shapeCfg, DeriveRuntimeOptions{
		Launch: launch, HolderExecutable: opts.HolderExecutable, EnableCheckpoint: opts.EnableCheckpoint, CheckpointMode: opts.CheckpointMode, BaseRoot: opts.BaseRoot, SandboxID: opts.SandboxID, PathID: opts.PathID,
		frozenCheckpoint: checkpointSizes != nil,
	}, checkpointSizes)
	if err != nil {
		return -1, err
	}
	shape.SandboxID = opts.SandboxID
	shape.PathID = opts.PathID
	shape.Executor = opts.Executor
	shape.CHBinary = opts.CHBinary
	shape.RuntimeRoot = opts.RuntimeRoot
	shape.BaseRoot = opts.BaseRoot
	shape.EnableCheckpoint = opts.EnableCheckpoint
	shape.CheckpointMode = opts.CheckpointMode
	shape.CurrentRun = opts.CurrentRun
	shape.RunID = opts.RunID
	shape.checkpointPlan = opts.checkpointPlan
	shape.checkpointOwner = opts.checkpointOwner
	shape.checkpointReleaseSources = opts.checkpointReleaseSources
	shape.Console = opts.StdioMode.Console
	shape.PingFatalThreshold = opts.PingFatalThreshold
	shape.StatsJSONPath = opts.StatsJSONPath
	shape.StatsInterval = opts.StatsInterval
	shape.NotifyReadiness = opts.NotifyReadiness
	shape.OnSentryNetworkReady = opts.OnSentryNetworkReady
	// A standalone command without a managed readiness consumer can finish
	// successfully before the app_started notification has been confirmed.
	// Keep the public Start/Launch contract and managed runs unchanged.
	shape.acceptCompletedRun = opts.NotifyReadiness == nil && !opts.EnableCheckpoint && opts.CurrentRun == nil
	shape.logf = func(f string, a ...any) { log.Printf("[sandbox-ctl] "+f, a...) }
	shape.preparedHost = &hostIdentity
	if err := preparation.seal(shape, &launch); err != nil {
		return -1, fmt.Errorf("seal cold preparation: %w", err)
	}
	r, err := Start(ctx, SandboxSpec{Runtime: shape, Launch: launch})
	if err != nil {
		return -1, err
	}
	return WaitRun(ctx, r)
}

// Preserve the original Store capability while a --from Bundle supplies the
// launch's ordinary Manifest graph. Closing this view does not close its owner.
func borrowRunStorage(opts RunOptions) (*artifact.ProcessStorage, error) {
	if opts.Storage != nil {
		selected := opts.Fetcher
		if selected == nil {
			selected = opts.Storage.Fetcher()
		}
		return opts.Storage.BorrowWithFetcher(selected), nil
	}
	return artifact.NewProcessStorageWithLocalAccess(opts.ManifestCfg, opts.CustomerKeyFn, opts.LocalCodec, opts.LocalRequired, opts.Fetcher)
}

// WaitRun adapts executable cancellation/signal policy to the SDK owner. It does
// not register signal handlers. A second retained CLI signal still escalates.
func WaitRun(ctx context.Context, r *Runtime) (int, error) {
	signals := runSignalsFromContext(ctx)
	done := ctx.Done()
	for {
		select {
		case <-r.exitDone:
			return r.exit.Code, errors.Join(r.exit.Err, r.WaitMemorySave(context.Background()), r.WaitLiveReceive(context.Background()))
		case sig := <-signals:
			r.markPhysicalRetirement()
			r.signals <- sig
		case <-done:
			done = nil
			// A retained OS signal is forwarded through signals. Plain parent
			// cancellation has no such signal and must still request shutdown.
			if signals == nil || !runShutdownRequested(ctx) {
				r.markPhysicalRetirement()
				r.signals <- syscall.SIGTERM
			}
		}
	}
}

// applyRunCaptureSources carries the logical and physical source resolvers into
// the live capture handler. In particular, a cold run opened from a local
// Manifest Bundle must retain its selector so later export/snapshot merge plans
// can identify and copy the exact parent Manifests instead of growing the layer
// graph as if every Bundle ref were remote.
func applyRunCaptureSources(params *VMParams, opts RunOptions) {
	params.Fetcher = opts.Fetcher
	params.BundleReader = opts.BundleReader
	params.BundleFetcher = opts.BundleFetcher
	params.RefLocations = opts.RefLocations
}

// ResolvePortableProjection resolves host kernel/runtime basename identities
// for C0. The kernel uses trusted sidecar metadata or one full hash;
// Image-to-Sandbox-E assembly shares this path.
func ResolvePortableProjection(cfg *config.SandboxConfig) (config.PortableProjection, error) {
	kernelRef, err := buildKernelRef(cfg.Boot.Kernel)
	if err != nil {
		return config.PortableProjection{}, fmt.Errorf("boot.kernel identity: %w", err)
	}
	runtimeRef, err := buildRuntimeRef(cfg.Boot.Runtime)
	if err != nil {
		return config.PortableProjection{}, fmt.Errorf("boot.runtime identity: %w", err)
	}
	return config.PortableProjection{KernelRef: kernelRef, RuntimeRef: runtimeRef}, nil
}

// ResolveRuntimeProjection verifies the host runtime bundle identity only.
// It reads the digest marker at the bundle's ZIP footer and never scans the
// artifact. Cold boot and restore retain this cheap footer check.
func ResolveRuntimeProjection(cfg *config.SandboxConfig) (string, error) {
	runtimeRef, err := buildRuntimeRef(cfg.Boot.Runtime)
	if err != nil {
		return "", fmt.Errorf("boot.runtime identity: %w", err)
	}
	return runtimeRef, nil
}

const kernelSidecarLimit = 4096

// optionalKernelRef consumes trusted deployment metadata at the configured
// binding's sibling path. The boolean is false only when that path itself is
// absent; a dangling link or a bad present file is an error.
func optionalKernelRef(uri string) (string, bool, error) {
	ref, err := manifest.ParseBaseRef(uri)
	if err != nil || ref.Scheme != manifest.RefSchemeFile || ref.Location != "" || !filepath.IsAbs(ref.Path) {
		return "", false, errors.New("expected absolute unlocated file:// binding")
	}
	if ref.Digest != "" {
		return "", false, errors.New("host kernel binding must be a path without an artifact identity")
	}
	path := ref.Path + ".sha256"
	if _, err := os.Lstat(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("kernel checksum %s: %w", path, err)
	}
	// O_NONBLOCK prevents a replaced FIFO from hanging startup before f.Stat.
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return "", false, fmt.Errorf("kernel checksum %s: %w", path, err)
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return "", false, fmt.Errorf("kernel checksum %s: %w", path, err)
	}
	if !st.Mode().IsRegular() {
		return "", false, fmt.Errorf("kernel checksum %s: expected readable regular file", path)
	}
	if st.Size() > kernelSidecarLimit {
		return "", false, fmt.Errorf("kernel checksum %s: exceeds %d bytes", path, kernelSidecarLimit)
	}
	raw, err := io.ReadAll(io.LimitReader(f, kernelSidecarLimit+1))
	if err != nil {
		return "", false, fmt.Errorf("kernel checksum %s: %w", path, err)
	}
	if len(raw) > kernelSidecarLimit {
		return "", false, fmt.Errorf("kernel checksum %s: exceeds %d bytes", path, kernelSidecarLimit)
	}
	digest, err := parseKernelChecksum(raw, filepath.Base(ref.Path))
	if err != nil {
		return "", false, fmt.Errorf("kernel checksum %s: %w", path, err)
	}
	return "file://" + filepath.Base(ref.Path) + "@digest:" + digest, true, nil
}

func parseKernelChecksum(raw []byte, basename string) (string, error) {
	record := string(raw)
	if strings.HasSuffix(record, "\n") {
		record = strings.TrimSuffix(record, "\n")
		record = strings.TrimSuffix(record, "\r")
	}
	if len(record) < 64 || strings.ContainsAny(record, "\r\n") {
		return "", errors.New("expected one SHA-256 record")
	}
	digest := record[:64]
	for _, c := range digest {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return "", errors.New("invalid SHA-256 digest")
		}
	}
	if tail := record[64:]; tail != "" && tail != "  "+basename && tail != " *"+basename {
		return "", errors.New("checksum filename does not match kernel basename or record is malformed")
	}
	return strings.ToLower(digest), nil
}

// VerifyKernelArtifact performs the cheap kernel preflight — the binding
// shape, that the file exists and is a regular file — without the full
// SHA-256 scan or sidecar lookup. Cold identity resolution performs this
// preflight before trusting a sidecar or hashing the payload.
func VerifyKernelArtifact(uri string) error {
	ref, err := manifest.ParseBaseRef(uri)
	if err != nil || ref.Scheme != manifest.RefSchemeFile || ref.Location != "" || !filepath.IsAbs(ref.Path) {
		return fmt.Errorf("expected absolute unlocated file:// binding")
	}
	if ref.Digest != "" {
		return errors.New("host kernel binding must be a path without an artifact identity")
	}
	f, err := os.Open(ref.Path)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() {
		return errors.New("kernel is not a regular file")
	}
	return nil
}

func buildKernelRef(uri string) (string, error) {
	if err := VerifyKernelArtifact(uri); err != nil {
		return "", err
	}
	if checksum, present, err := optionalKernelRef(uri); err != nil {
		return "", err
	} else if present {
		return checksum, nil
	}
	ref, err := manifest.ParseBaseRef(uri)
	if err != nil || ref.Scheme != manifest.RefSchemeFile || ref.Location != "" || !filepath.IsAbs(ref.Path) {
		return "", fmt.Errorf("expected absolute unlocated file:// binding")
	}
	if ref.Digest != "" {
		return "", errors.New("host kernel binding must be a path without an artifact identity")
	}
	f, err := os.Open(ref.Path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return "", err
	}
	if !st.Mode().IsRegular() {
		return "", errors.New("kernel is not a regular file")
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, f); err != nil {
		return "", err
	}
	return "file://" + filepath.Base(ref.Path) + "@digest:" + hex.EncodeToString(hash.Sum(nil)), nil
}

// chShutdownGrace bounds how long we wait for CH to exit cleanly after
// forwarding the first SIGTERM. Cold-target hangs in production observed
// CH not draining the signal for >50 minutes because vCPU was stuck;
// without this escalation, sandbox-ctl waits indefinitely on cmd.Wait.
const chShutdownGrace = 5 * time.Second

// MemoryController holds the memory.high lifecycle lock only around sandbox-local
// cgroupfs reads and writes. A brief retry window lets ordered shutdown wait out
// that commit without blocking the signal loop. Persistent contention is treated
// as an active lifecycle operation, where waiting for the lock could deadlock
// with snapshot destroy waiting for this same CH process to exit.
const (
	memoryHighLockRetryInterval = 10 * time.Millisecond
	memoryHighLockRetryWindow   = 100 * time.Millisecond
)

// liftVMMMemoryHigh temporarily removes memory.high throttling from the VMM
// cgroup. Lifecycle API calls need every CH thread to return to userspace; a
// thread sleeping in mem_cgroup_handle_over_high cannot acknowledge pause or
// ordered shutdown even though sandbox-ctl itself remains responsive outside
// the cgroup. memory.max remains in force while memory.high is lifted. The
// advisory lock is also taken by MemoryController, so a local Budget update
// cannot reinstate throttling inside the lifecycle critical section.
func liftVMMMemoryHigh(cgroupPath string) ([]byte, *os.File, error) {
	return liftVMMMemoryHighWithLock(cgroupPath, unix.LOCK_EX)
}

func tryLiftVMMMemoryHigh(cgroupPath string) ([]byte, *os.File, error) {
	return liftVMMMemoryHighWithLock(cgroupPath, unix.LOCK_EX|unix.LOCK_NB)
}

func liftVMMMemoryHighWithLock(cgroupPath string, lockOperation int) ([]byte, *os.File, error) {
	if cgroupPath == "" {
		return nil, nil, nil
	}
	lock, err := os.Open(cgroupPath)
	if err != nil {
		return nil, nil, fmt.Errorf("open memory.high lifecycle lock: %w", err)
	}
	fail := func(err error) ([]byte, *os.File, error) {
		_ = lock.Close()
		return nil, nil, err
	}
	if err := unix.Flock(int(lock.Fd()), lockOperation); err != nil {
		return fail(fmt.Errorf("lock memory.high lifecycle: %w", err))
	}
	path := filepath.Join(cgroupPath, "memory.high")
	previous, err := os.ReadFile(path)
	if err != nil {
		return fail(fmt.Errorf("read %s: %w", path, err))
	}
	if strings.TrimSpace(string(previous)) == "max" {
		return previous, lock, nil
	}
	if err := os.WriteFile(path, []byte("max"), 0o644); err != nil {
		return fail(fmt.Errorf("write %s: %w", path, err))
	}
	return previous, lock, nil
}

// restoreVMMMemoryHigh restores a value saved by liftVMMMemoryHigh only while
// the file still contains "max". MemoryController updates are serialized by the
// lifecycle lock; the conditional write also avoids overwriting a change made by
// an external writer that does not participate in that lock.
func restoreVMMMemoryHigh(cgroupPath string, previous []byte) (bool, error) {
	if cgroupPath == "" || previous == nil || strings.TrimSpace(string(previous)) == "max" {
		return false, nil
	}
	path := filepath.Join(cgroupPath, "memory.high")
	current, err := os.ReadFile(path)
	if err != nil {
		return false, fmt.Errorf("read %s: %w", path, err)
	}
	if strings.TrimSpace(string(current)) != "max" {
		return false, nil
	}
	if err := os.WriteFile(path, previous, 0o644); err != nil {
		return false, fmt.Errorf("write %s: %w", path, err)
	}
	return true, nil
}

// processSignaler is the subset of *os.Process needed by
// waitForCHWithSignalEscalation, exposed for testability.
type processSignaler interface {
	Signal(sig os.Signal) error
}

type chShutdownOptions struct {
	requestStop func(context.Context) error
	throttle    *throttleDrain
	deadline    func() time.Time
	frozen      func() bool
}

// waitForCHWithSignalEscalation blocks until doneCh fires, driving CH
// shutdown when host SIGTERM/SIGINT arrives. Shutdown path (in order):
//
//  1. PUT /api/v1/vmm.shutdown via chapi — CH performs an ordered
//     internal cleanup (stop vCPU → destroy devices → release memory
//     zones → close sockets → exit), avoiding the slow Linux reaper
//     unmap-on-SIGKILL path that hurts host-oversubscribe density
//     scenarios (see density-perf forensics: 8 GiB zone × 8 sandbox
//     teardown spent ~31 s in kernel mm-lock contention after SIGKILL).
//  2. If lifting memory.high or the API call fails (CH dead, socket closed,
//     etc.) fall back to forwarding SIGTERM to the CH process.
//  3. The grace timer spans both preparation and API calls; at its deadline,
//     escalate to SIGKILL if the sole CH reaper has not completed.
//  4. A second SIGTERM/INT from the user escalates immediately.
//
// chSock is empty for tests that exercise only the signal path; in that
// case we skip step 1 and go straight to SIGTERM (matches the old
// behavior).
func waitForCHWithSignalEscalation(
	doneCh <-chan error,
	sigCh <-chan os.Signal,
	proc processSignaler,
	chPid int,
	chSock string,
	cgroupPath string,
	chRespDeadline time.Duration,
	grace time.Duration,
	logf func(format string, args ...any),
	options ...chShutdownOptions,
) error {
	var control chShutdownOptions
	if len(options) > 0 {
		control = options[0]
	}
	isFrozen := func() bool { return control.frozen != nil && control.frozen() }
	var killTimer *time.Timer
	var killCh <-chan time.Time
	var drainCh <-chan error
	var memoryHighLockRetryTimer *time.Timer
	var memoryHighLockRetryCh <-chan time.Time
	var memoryHighLockRetryDeadline time.Time
	var memoryHighLock *os.File
	var pendingShutdownSignal os.Signal
	shutdownInitiated := false
	var shutdownCtx context.Context
	var cancelShutdown context.CancelFunc
	var apiResult <-chan error
	startDeadline := func() {
		deadline := time.Now().Add(grace)
		if control.deadline != nil {
			if ownerDeadline := control.deadline(); !ownerDeadline.IsZero() && ownerDeadline.Before(deadline) {
				deadline = ownerDeadline
			}
		}
		shutdownCtx, cancelShutdown = context.WithDeadline(context.Background(), deadline)
		// This timer starts before memory.high draining or any API round trip.
		killTimer = time.NewTimer(time.Until(deadline))
		killCh = killTimer.C
	}
	finishShutdownRequest := func(sig os.Signal, useAPI bool) {
		if isFrozen() {
			_ = proc.Signal(syscall.SIGKILL)
			return
		}
		if useAPI {
			result := make(chan error, 1)
			apiResult = result
			go func() {
				if control.requestStop != nil {
					result <- control.requestStop(shutdownCtx)
					return
				}
				result <- (chapi.Client{Sock: chSock, RespDeadline: chRespDeadline}).ShutdownVMMContext(shutdownCtx)
			}()
			logf("received %v, requesting executor shutdown within the original shutdown deadline", sig)
			return
		}
		logf("received %v, forwarding SIGTERM to CH within the original shutdown deadline", sig)
		_ = proc.Signal(syscall.SIGTERM)
	}
	attemptShutdownRequest := func(sig os.Signal) {
		useAPI := false
		if chSock != "" {
			previousHigh, lock, liftErr := tryLiftVMMMemoryHigh(cgroupPath)
			if liftErr != nil {
				if errors.Is(liftErr, unix.EWOULDBLOCK) {
					now := time.Now()
					if memoryHighLockRetryDeadline.IsZero() {
						memoryHighLockRetryDeadline = now.Add(memoryHighLockRetryWindow)
						logf("received %v, memory.high lifecycle lock busy; retrying for up to %s before SIGTERM fallback", sig, memoryHighLockRetryWindow)
					}
					remaining := time.Until(memoryHighLockRetryDeadline)
					if remaining > 0 {
						retryDelay := memoryHighLockRetryInterval
						if remaining < retryDelay {
							retryDelay = remaining
						}
						pendingShutdownSignal = sig
						memoryHighLockRetryTimer = time.NewTimer(retryDelay)
						memoryHighLockRetryCh = memoryHighLockRetryTimer.C
						return
					}
					memoryHighLockRetryDeadline = time.Time{}
					if isFrozen() {
						logf("received %v, memory.high lifecycle lock remained busy; sending SIGKILL to fence potential capture", sig)
						_ = proc.Signal(syscall.SIGKILL)
						return
					}
					logf("received %v, memory.high lifecycle lock remained busy for %s; falling back to SIGTERM", sig, memoryHighLockRetryWindow)
				} else {
					memoryHighLockRetryDeadline = time.Time{}
					logf("received %v, could not lift VMM memory.high before shutdown: %v", sig, liftErr)
				}
			} else {
				memoryHighLockRetryDeadline = time.Time{}
				memoryHighLock = lock
				if previousHigh != nil && strings.TrimSpace(string(previousHigh)) != "max" {
					logf("received %v, lifted VMM memory.high for ordered shutdown", sig)
				}
				if lock != nil && control.throttle != nil && !isFrozen() {
					deadline := time.Now().Add(memoryHighThrottleDrain)
					pendingShutdownSignal = sig
					result := make(chan error, 1)
					drainCh = result
					go func() {
						result <- control.throttle.wait(shutdownCtx, lock, nil, deadline, logf)
					}()
					return
				}
				useAPI = true
			}
		}
		finishShutdownRequest(sig, useAPI)
	}
	for {
		select {
		case sig := <-sigCh:
			if !shutdownInitiated {
				shutdownInitiated = true
				startDeadline()
				attemptShutdownRequest(sig)
			} else {
				logf("received %v while shutdown in progress, sending SIGKILL now", sig)
				if cancelShutdown != nil {
					cancelShutdown()
				}
				apiResult = nil
				_ = proc.Signal(syscall.SIGKILL)
				if memoryHighLockRetryTimer != nil {
					memoryHighLockRetryTimer.Stop()
					memoryHighLockRetryTimer = nil
				}
				memoryHighLockRetryCh = nil
				if killTimer != nil {
					killTimer.Stop()
				}
				killCh = nil
			}
		case <-memoryHighLockRetryCh:
			memoryHighLockRetryCh = nil
			memoryHighLockRetryTimer = nil
			attemptShutdownRequest(pendingShutdownSignal)
		case err := <-drainCh:
			drainCh = nil
			if shutdownCtx.Err() != nil {
				// Escalation has already been requested or is due.
				continue
			}
			if err != nil {
				logf("memory.high: %v, terminating CH", err)
				_ = proc.Signal(syscall.SIGKILL)
				continue
			}
			finishShutdownRequest(pendingShutdownSignal, true)
		case err := <-apiResult:
			apiResult = nil
			if err != nil {
				if isFrozen() {
					_ = proc.Signal(syscall.SIGKILL)
				} else {
					logf("executor shutdown failed (%v), forwarding SIGTERM within the original deadline", err)
					_ = proc.Signal(syscall.SIGTERM)
				}
			}
		case <-killCh:
			logf("CH reached the shutdown deadline, sending SIGKILL pid=%d", chPid)
			if cancelShutdown != nil {
				cancelShutdown()
			}
			apiResult = nil
			if memoryHighLockRetryTimer != nil {
				memoryHighLockRetryTimer.Stop()
			}
			memoryHighLockRetryCh = nil
			_ = proc.Signal(syscall.SIGKILL)
			killCh = nil
		case waitErr := <-doneCh:
			if cancelShutdown != nil {
				cancelShutdown()
			}
			if memoryHighLockRetryTimer != nil {
				memoryHighLockRetryTimer.Stop()
			}
			if drainCh != nil {
				// Join after cancellation before closing the pinned directory.
				<-drainCh
			}
			if killTimer != nil {
				killTimer.Stop()
			}
			if memoryHighLock != nil {
				if err := memoryHighLock.Close(); err != nil {
					logf("release VMM memory.high lifecycle lock: %v", err)
				}
			}
			return waitErr
		}
	}
}

// writeUffdStats emits a one-line-per-counter human readable summary
// of uffd handler counters to w. Designed to be quick to eyeball when
// e2e_sandbox_cold dumps stderr.
func writeUffdStats(w io.Writer, s map[string]uint64) {
	fmt.Fprintln(w, "[uffd-stats]")
	keys := []string{
		"faults_absent",
		"faults_released",
		"faults_loaded",
		"zeropage_calls",
		"copy_calls",
		"pages_zeroed",
		"pages_copied",
		"wakes",
		"remove_events",
		"remove_q_dropped",
		"remove_events_batched",
		"madvise_calls",
		"madvise_bytes",
		"backend_lookup_miss",
		"errors",
		"fault_queue_wait_ns",
		"fault_queue_wait_p50",
		"fault_queue_wait_p95",
		"fault_queue_wait_p99",
		"fault_queue_depth",
		"fault_queue_depth_hwm",
		"fault_inflight",
		"fault_inflight_hwm",
		"source_read_calls",
		"source_read_bytes",
		"source_read_ns",
		"urgent_copy_calls",
		"urgent_copy_ns",
		"urgent_zero_calls",
		"urgent_zero_ns",
		"tail_submitted",
		"tail_dropped_busy",
		"tail_canceled",
		"tail_buffered_data",
		"tail_deferred_data",
		"tail_zero",
		"tail_pages_planned",
		"tail_pages_completed",
		"tail_copy_ns",
		"tail_zero_ns",
		"tail_conflicts",
		"tail_partial",
	}
	for _, k := range keys {
		fmt.Fprintf(w, "  %-20s %d\n", k, s[k])
	}
}

// guestDevPath maps a 0-based device index to its guest block device. virtio-blk
// names devices vda, vdb, … in CH --disk order; root takes the first 1-2, data
// disks the rest. Index stays < 26 (root ≤ 2 + 8 data disks × 2 = 18 max).
func guestDevPath(i int) string { return "/dev/vd" + string(rune('a'+i)) }

// resolveDiskMounts fills the type=disk MountSpecs with their resolved guest
// devices: it maps each mount's source (a boot.disks[] name) to that disk's
// ordinal and CH-order device path(s), and clears Source (the name is not sent
// to the guest — only the ordinal + devices). Device order is root first (1 or
// 2 devices), then each boot.disks[] entry in array order.
func resolveDiskMounts(mounts []proto.MountSpec, disks []config.DiskConfig, rootSingle bool) {
	first := make([]int, len(disks))
	next := 1
	if !rootSingle {
		next = 2
	}
	ord := make(map[string]int, len(disks))
	for i := range disks {
		ord[disks[i].Name] = i
		first[i] = next
		if disks[i].RootConfig.Single() {
			next++
		} else {
			next += 2
		}
	}
	for mi := range mounts {
		m := &mounts[mi]
		if m.Type != "disk" {
			continue
		}
		i := ord[m.Source] // validated to exist by config.validateDisks
		d := &disks[i]
		// A fresh guest has no cached state for an already-bound disk. Mount it
		// during Launch. Memory Restore retains the original autofs state.
		m.DiskSlot = d.Unbound()
		m.DiskSlotDeclared = d.Slot != nil
		m.DiskIndex = i
		m.Source = ""
		if d.RootConfig.Single() {
			m.DiskOverlay = false
			m.DiskDevs = []string{guestDevPath(first[i])}
		} else {
			m.DiskOverlay = true
			m.DiskDevs = []string{guestDevPath(first[i]), guestDevPath(first[i] + 1)}
		}
	}
}

// allQuiescer drives Quiesce/Resume on every vhost backend together (root +
// data-disk devices, in device order).
type allQuiescer struct{ servers []*vhost.Server }

func (q *allQuiescer) Quiesce() {
	for _, s := range q.servers {
		s.Quiesce()
	}
}
func (q *allQuiescer) Resume() {
	// LIFO so callers of Quiesce see fully-paused state before any
	// resume kicks the backends.
	for i := len(q.servers) - 1; i >= 0; i-- {
		q.servers[i].Resume()
	}
}

// SnapshotHandler bundles the live state needed to service one
// snapshot_request on ctl.sock. Both Run (cold-start) and restore.Run
// build one of these and pass it to ctl.sock listener; lifecycle code
// that owns the bundle holds references; the snapshot path consumes
// them when a request arrives.
type SnapshotHandler struct {
	sentry                   *sentryProcess
	throttle                 *throttleDrain
	runtime                  *Runtime
	CurrentRun               *artifact.CurrentRun
	MemoryLayout             snapshot.MemoryLayout
	CaptureMemory            func(context.Context) (*memory.CaptureView, error)
	checkpointMaintenance    *diffstore.DirectoryMaintenance
	checkpointOwnershipReady chan struct{}
	checkpointOwnershipErr   error
	EnableCheckpoint         bool
	// Deprecated: only selects automatic Live reception (including BindDisk). New checkpoints use local.
	CheckpointMode string
	CheckpointDir  string // derived from the owning VM BaseDir
	usageSampler   *usage.Sampler
	Cfg            *config.SandboxConfig
	PortableConfig *config.PortableSandboxConfig
	SourceBinding  *RunSourceBinding
	MemoryBinding  *MemorySourceBinding
	ManifestCfg    *config.ManifestConfig   // storage settings for local/bundle capture
	Storage        *artifact.ProcessStorage // borrowed exact Live/checkpoint resolution scope
	Fetcher        fetch.Fetcher
	BundleReader   *manifestbundle.Reader
	BundleFetcher  *manifestbundle.ManifestFetcher
	RefLocations   config.RefLocations
	CustomerKeyFn  ingest.CustomerKeyFunc
	LocalCodec     tarstream.Codec
	LocalRequired  bool
	SandboxID      string // required: snapshot.Take rejects empty
	Memfd          *memory.Memfd
	Disks          []SnapDiskRef   // writable diffs to capture, logical order (root, then data disks)
	Servers        []*vhost.Server // all vhost servers (quiesced together around the dump)
	CHSock         string
	RunDir         string
	Pinger         *guestlink.Pinger        // optional; if non-nil, paused around quiesce/Take
	Forwarder      *Forwarder               // optional; if non-nil, paused + active relays collapsed around quiesce
	Reattach       func() error             // optional; re-establishes the stdio MUX whenever a snapshot attempt resumes
	Memory         *resctl.MemoryController // optional; blocks local Budget mutation across capture
	CHProcess      func() processSignaler   // late-bound after CH starts; used to guarantee destroy completion
	Context        context.Context
	Logf           func(string, ...any)

	diskRefsMu sync.RWMutex // protects copies of the active disk list during online checkpoint listing
	capture    captureGate
}

// captureGate serializes export and snapshot for one live VM. A committed
// non-resume capture is terminal through retirement and response delivery;
// no second capture may enter while its continuation is still running.
type captureGate struct {
	checkpointID   string
	runtimeOutcome string
	fatalPing      bool
	mu             sync.Mutex
	active         bool
	activeCapture  bool
	terminal       bool
	changed        chan struct{}
}

type terminalCaptureError struct{ err error }

func (e *terminalCaptureError) Error() string { return e.err.Error() }
func (e *terminalCaptureError) Unwrap() error { return e.err }

func isTerminalCaptureError(err error) bool {
	var terminal *terminalCaptureError
	return errors.As(err, &terminal)
}

func (g *captureGate) begin() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.beginLocked()
}

func (g *captureGate) beginLocked() error {
	if g.terminal {
		return errors.New("sandbox capture already committed and shutdown is in progress")
	}
	if g.active {
		return errors.New("sandbox capture already in progress")
	}
	g.active = true
	return nil
}

func (g *captureGate) finish(terminal bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.finishLocked(terminal)
}

func (g *captureGate) finishLocked(terminal bool) {
	g.active = false
	g.activeCapture = false
	g.terminal = g.terminal || terminal
	if g.changed != nil {
		close(g.changed)
		g.changed = nil
	}
}

// Live preparation rejoins on a gate transition, without polling and without
// holding the gate during network I/O. Cleanup may release a reservation after
// a terminal capture, but it cannot publish another topology.
func (g *captureGate) enterLive(ctx context.Context, cleanup bool) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		g.mu.Lock()
		if !g.active {
			if g.terminal && !cleanup {
				g.mu.Unlock()
				return errors.New("capture retired during Live bind preparation")
			}
			g.active = true
			g.mu.Unlock()
			return nil
		}
		if g.changed == nil {
			g.changed = make(chan struct{})
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

// Handle dispatches one ctl snapshot_request. A destroy-mode response owns its
// lifecycle continuation: ordinary captures use AfterWrite, while committed
// frozen-memory captures use BeforeWrite to finish normal resource retirement
// before reporting success. ctl.Server and Runtime.Snapshot honor both hooks;
// direct handler adapters must do the same, including response-write failures.
func (h *SnapshotHandler) Handle(req ctl.Request) (ctl.Response, error) {
	return h.handle(req, "", nil)
}

func (h *SnapshotHandler) snapshotAdmission(backendCtx context.Context) func(context.Context, ctl.Request) error {
	return func(ctx context.Context, req ctl.Request) error {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(backendCtx, cancel)
		defer stop()
		if err := h.validateCaptureRetention(ctx, req); err != nil {
			return err
		}
		// Ownership may still belong to the predecessor after early resume.
		// Keep that wait cancellable by the socket until capture is admitted.
		return h.waitCheckpointOwnership(ctx)
	}
}

// Validate the capability and exact host permit before capture admission.
// Older holders remain independently charged and do not gate this generation.
func (h *SnapshotHandler) validateCaptureRetention(ctx context.Context, req ctl.Request) error {
	if h.sentry != nil && (req.CheckpointID == "" || req.ResumeAfter || req.Type == ctl.TypeExportRequest || req.Mode == ctl.SnapshotModeBundle) {
		return errors.New("gvisor requires a local checkpoint with memory and source retirement")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := checkpointMemoryRetention(req, RunOptions{EnableCheckpoint: h.EnableCheckpoint, CheckpointMode: h.CheckpointMode, runtime: h.runtime, CurrentRun: h.CurrentRun})
	return err
}

func (h *SnapshotHandler) handle(req ctl.Request, cgroupPath string, chExited <-chan struct{}) (ctl.Response, error) {
	return h.handleContext(h.Context, req, cgroupPath, chExited)
}
func (h *SnapshotHandler) handleContext(ctx context.Context, req ctl.Request, cgroupPath string, chExited <-chan struct{}) (resp ctl.Response, err error) {
	if req.Type == "" {
		req.Type = ctl.TypeSnapshotRequest
	}
	req = ctl.NormalizeCaptureRequest(req)
	if err := ctl.ValidateCaptureRequest(req); err != nil {
		return resp, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() {
		if req.HostRetirement != nil && err != nil && resp.AfterWrite == nil && resp.BeforeWrite == nil && !isTerminalCaptureError(err) && !errors.Is(err, ctl.ErrCheckpointUnsupported) {
			err = errors.Join(ctl.ErrCaptureRejected, err)
		}
	}()
	if err := h.validateCaptureRetention(ctx, req); err != nil {
		h.rejectedCheckpoint(req)
		return ctl.Response{}, err
	}
	if err := h.waitCheckpointOwnership(ctx); err != nil {
		return resp, err
	}
	if err := h.capture.beginCapture(req.CheckpointID); err != nil {
		return ctl.Response{}, err
	}
	attempt := captureAttempt{outcome: ctl.RuntimeUnknown}
	defer func() {
		h.capture.finishCapture(attempt, req.ResumeAfter, resp, err)
	}()
	// Bind and capture share the gate. A failed descriptor handoff can
	// leave a durable writer whose Sentry acknowledgement is still unknown.
	if h.sentry != nil && h.sentry.disks.pending() {
		attempt.outcome = ctl.RuntimeUnchanged
		return resp, fmt.Errorf("%w: slot activation pending", ctl.ErrDiskPending)
	}
	opts := RunOptions{
		sentry:         h.sentry,
		captureAttempt: &attempt,
		runtime:        h.runtime, CurrentRun: h.CurrentRun, checkpointStorage: h.Storage, Storage: h.Storage,
		usageSampler: h.usageSampler, checkpointDir: h.CheckpointDir, EnableCheckpoint: h.EnableCheckpoint, CheckpointMode: h.CheckpointMode,
		memoryLayout:  h.MemoryLayout,
		captureMemory: h.CaptureMemory,
		Cfg:           h.Cfg, PortableConfig: h.PortableConfig, SourceBinding: h.SourceBinding, MemoryBinding: h.MemoryBinding,
		ManifestCfg: h.ManifestCfg, SandboxID: h.SandboxID,
		Fetcher: h.Fetcher, BundleReader: h.BundleReader, BundleFetcher: h.BundleFetcher, RefLocations: h.RefLocations,
		CustomerKeyFn: h.CustomerKeyFn, LocalCodec: h.LocalCodec, LocalRequired: h.LocalRequired,
	}
	var chProcess processSignaler
	if h.CHProcess != nil {
		chProcess = h.CHProcess()
		if chProcess == nil {
			return ctl.Response{}, errors.New("snapshot: Cloud Hypervisor process is not started")
		}
	}
	opts.throttle = h.throttle
	attempt.outcome = ctl.RuntimeUnchanged
	resp, err = handleSnapshotRequest(ctx, req, opts, h.Memfd, h.Disks, h.Servers, h.CHSock, h.RunDir, cgroupPath, chExited, chProcess, h.Pinger, h.Forwarder, h.Reattach, h.Memory, h.Logf)

	return resp, err
}

// HandleExport follows the same response-ownership contract as Handle.
func (h *SnapshotHandler) HandleExport(req ctl.Request) (ctl.Response, error) {
	return h.handleExport(req, "", nil)
}

func (h *SnapshotHandler) handleExport(req ctl.Request, cgroupPath string, chExited <-chan struct{}) (ctl.Response, error) {
	return h.handleExportContext(h.Context, req, cgroupPath, chExited)
}
func (h *SnapshotHandler) handleExportContext(ctx context.Context, req ctl.Request, cgroupPath string, chExited <-chan struct{}) (resp ctl.Response, err error) {
	if h.sentry != nil {
		return resp, errors.New("gvisor: export is unavailable")
	}
	if req.Type == "" {
		req.Type = ctl.TypeExportRequest
	}
	req = ctl.NormalizeCaptureRequest(req)
	if err := ctl.ValidateCaptureRequest(req); err != nil {
		return resp, err
	}
	if err := h.waitCheckpointOwnership(ctx); err != nil {
		return resp, err
	}
	if err := h.capture.beginCapture(req.CheckpointID); err != nil {
		return ctl.Response{}, err
	}
	attempt := captureAttempt{outcome: ctl.RuntimeUnknown}
	defer func() {
		h.capture.finishCapture(attempt, req.ResumeAfter, resp, err)
	}()
	opts := RunOptions{
		captureAttempt: &attempt,
		runtime:        h.runtime, CurrentRun: h.CurrentRun, checkpointStorage: h.Storage, Storage: h.Storage,
		usageSampler: h.usageSampler, checkpointDir: h.CheckpointDir, EnableCheckpoint: h.EnableCheckpoint, CheckpointMode: h.CheckpointMode,
		memoryLayout: h.MemoryLayout,
		Cfg:          h.Cfg, PortableConfig: h.PortableConfig, SourceBinding: h.SourceBinding, MemoryBinding: h.MemoryBinding,
		ManifestCfg: h.ManifestCfg, SandboxID: h.SandboxID,
		Fetcher: h.Fetcher, BundleReader: h.BundleReader, BundleFetcher: h.BundleFetcher, RefLocations: h.RefLocations,
		CustomerKeyFn: h.CustomerKeyFn, LocalCodec: h.LocalCodec, LocalRequired: h.LocalRequired,
	}
	var chProcess processSignaler
	if h.CHProcess != nil {
		chProcess = h.CHProcess()
		if chProcess == nil {
			return ctl.Response{}, errors.New("export: Cloud Hypervisor process is not started")
		}
	}
	opts.throttle = h.throttle
	attempt.outcome = ctl.RuntimeUnchanged
	return handleExportRequest(ctx, req, opts, h.Disks, h.Servers, h.CHSock, h.RunDir,
		cgroupPath, chExited, chProcess, h.Pinger, h.Forwarder, h.Reattach, h.Memory, h.Logf)
}

func handleExportRequest(
	ctx context.Context,
	req ctl.Request,
	opts RunOptions,
	disks []SnapDiskRef,
	servers []*vhost.Server,
	chSock, runDir, cgroupPath string,
	chExited <-chan struct{},
	chProcess processSignaler,
	pinger *guestlink.Pinger,
	forwarder *Forwarder,
	reattachMUX func() error,
	memoryController *resctl.MemoryController,
	logf func(string, ...any),
) (resp ctl.Response, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	wantReferences := false

	if req.Type == "" {
		req.Type = ctl.TypeExportRequest
	}
	req = ctl.NormalizeCaptureRequest(req)
	if err := ctl.ValidateCaptureRequest(req); err != nil {
		return resp, err
	}
	if req.DiskName != "" {
		if _, err := selectedCaptureDisk(opts, disks, req.DiskName); err != nil {
			return resp, err
		}
	}
	req, err = prepareNamedCapture(req, opts, disks)
	if err != nil {
		return ctl.Response{}, err
	}
	opts.namedCheckpoint = req.CheckpointID != ""
	mode, err := captureMode(req, opts)
	if err != nil {
		return ctl.Response{}, err
	}
	if req.DropCaches != nil {
		return ctl.Response{}, errors.New("export does not accept drop_caches")
	}
	if req.MergeRef != nil {
		return ctl.Response{}, errors.New("export does not accept memory merge options")
	}
	if err := validateSandboxID(opts.SandboxID); err != nil {
		return ctl.Response{}, fmt.Errorf("export: %w", err)
	}
	if opts.PortableConfig == nil {
		return ctl.Response{}, errors.New("export: live Sandbox C0/source binding is unavailable")
	}
	if err := opts.PortableConfig.Validate(); err != nil {
		return ctl.Response{}, fmt.Errorf("export: immutable C0: %w", err)
	}
	if opts.Cfg == nil {
		return ctl.Response{}, errors.New("export: runtime host configuration is unavailable")
	}
	if len(disks) != 1+len(opts.PortableConfig.Boot.Disks) {
		return ctl.Response{}, fmt.Errorf("export: runtime disk count %d does not match C0 disk count %d", len(disks), 1+len(opts.PortableConfig.Boot.Disks))
	}

	if req.OutDir == "" {
		return ctl.Response{}, errors.New("capture requires an output directory")
	}

	if mode == ctl.SnapshotModeBundle && opts.ManifestCfg == nil {
		return ctl.Response{}, errors.New("export Bundle mode requires manifest configuration")
	}
	if strings.TrimSpace(chSock) == "" {
		return ctl.Response{}, errors.New("export: Cloud Hypervisor API socket is unavailable")
	}
	if strings.TrimSpace(runDir) == "" {
		return ctl.Response{}, errors.New("export: run directory is unavailable")
	}
	if reattachMUX == nil && (req.ResumeAfter || chProcess == nil) {
		return ctl.Response{}, errors.New("export: stdio MUX re-attach is unavailable and capture recovery cannot be guaranteed")
	}

	for i := range disks {
		if req.DiskName != "" && (i == 0 || opts.PortableConfig.Boot.Disks[i-1].Name != req.DiskName) {
			continue
		}
		if i > 0 && opts.PortableConfig != nil && i <= len(opts.PortableConfig.Boot.Disks) && opts.PortableConfig.Boot.Disks[i-1].Unbound() && disks[i].Slot && disks[i].SnapshotView == nil {
			continue
		}
		if disks[i].SnapshotView == nil || disks[i].Size <= 0 {
			return ctl.Response{}, fmt.Errorf("export: disk %d has invalid SnapshotView/size", i)
		}
	}

	var receiver *artifact.LocalDiskCapture
	if req.DiskName != "" && req.CheckpointID == "" {
		var storage *artifact.ProcessStorage
		storage, err = artifact.NewProcessStorageWithLocalAccess(opts.ManifestCfg, opts.CustomerKeyFn, opts.LocalCodec, opts.LocalRequired, opts.Fetcher)
		if err != nil {
			return resp, err
		}
		defer func() { err = errors.Join(err, storage.Close()) }()
		receiver, err = storage.NewLocalDiskCapture(ctx, artifact.LocalCaptureTarget{Directory: req.OutDir, Mode: mode})
		if err != nil {
			return resp, err
		}
		defer func() { err = errors.Join(err, receiver.Close()) }()
	}
	if err := ensureSnapshotDir(req.OutDir); err != nil {
		return ctl.Response{}, fmt.Errorf("export output directory: %w", err)
	}

	var diffs []snapshot.DiskDiff
	var captureC0 *config.PortableSandboxConfig
	var parentRef string
	var beforeRefs []string
	var mergeBaseOpener snapshot.MergeBaseOpener
	var frozenCapture func(context.Context) (*snapshot.SandboxOutput, error)
	var (
		sink                  snapshot.ArtifactSink
		bundleSink            *snapshot.BundleSink
		dependencyPlan        *snapshotBundlePlan
		bundleRefReplacements map[string]string
		sinkOpen              bool
		dependencyPlanOpen    bool
	)

	if req.DiskName == "" {
		sourceGuard, err := protectCaptureParents(ctx, opts, false)
		if err != nil {
			return ctl.Response{}, err
		}
		if sourceGuard != nil {
			defer func() { err = errors.Join(err, sourceGuard.Close()) }()
		}
		var recordOriginal func(string)
		if wantReferences {
			recordOriginal = func(raw string) { beforeRefs = append(beforeRefs, raw) }
		}
		var diskMerged []bool
		opts, diffs, diskMerged, mergeBaseOpener, err = prepareCheckpointDisks(ctx, opts, disks, recordOriginal)
		if err != nil {
			return ctl.Response{}, fmt.Errorf("export: checkpoint disks: %w", err)
		}
		prospectiveParentRef := ""
		if opts.SourceBinding != nil {
			prospectiveParentRef = opts.SourceBinding.SandboxRef
		}
		if err := validateNamedCaptureGraph(req.CheckpointID, opts.PortableConfig, prospectiveParentRef, diskMerged); err != nil {
			return ctl.Response{}, fmt.Errorf("export: prospective C1: %w", err)
		}

		defer func() {
			if sinkOpen {
				err = errors.Join(err, sink.Close())
			}
		}()
		defer func() {
			if dependencyPlanOpen {
				err = errors.Join(err, dependencyPlan.Close())
			}
		}()
		if mode == ctl.SnapshotModeBundle {
			admission, admissionErr := opts.ManifestCfg.WriteAdmission(ctx)
			if admissionErr != nil {
				return ctl.Response{}, fmt.Errorf("export Bundle admission: %w", admissionErr)
			}
			plan, planErr := prepareSnapshotBundlePlan(ctx, opts, nil, diskMerged, req.OutDir, admission)
			if planErr != nil {
				return ctl.Response{}, planErr
			}
			dependencyPlan = plan
			dependencyPlanOpen = true
			bundleSink, err = snapshot.NewPlannedBundleSink(req.OutDir, opts.SandboxID,
				opts.ManifestCfg, opts.CustomerKeyFn, admission, plan.Refs(), logf)
			if err != nil {
				return ctl.Response{}, err
			}
			sink = bundleSink
			sinkOpen = true
		} else {

			sink = snapshot.NewFileSink(req.OutDir, opts.SandboxID, opts.LocalCodec, opts.LocalRequired, logf)

			sinkOpen = true
			dependencyPlan, err = prepareSnapshotDependencyPlan(ctx, opts, nil, diskMerged, req.OutDir, store.WriteAdmission{}, false, wantReferences)
			if err != nil {
				return ctl.Response{}, err
			}
			dependencyPlanOpen = true
		}
		if wantReferences {
			beforeRefs = append(beforeRefs, dependencyPlan.beforeRefs...)
		}
		if bundleSink != nil {
			bundleRefReplacements, err = dependencyPlan.Ingest(ctx, bundleSink, logf)
		} else {
			bundleRefReplacements, err = dependencyPlan.Emit(ctx, sink, logf)
		}
		planCloseErr := dependencyPlan.Close()
		dependencyPlanOpen = false
		if err != nil || planCloseErr != nil {
			return ctl.Response{}, fmt.Errorf("export dependencies: %w", errors.Join(err, planCloseErr))
		}
		parentRef = ""
		if opts.SourceBinding != nil {
			parentRef = opts.SourceBinding.SandboxRef
		}
		captureC0 = opts.PortableConfig
		if len(bundleRefReplacements) != 0 {
			captureC0, err = captureC0.RewriteDiskArtifactRefs(bundleRefReplacements)
			if err != nil {
				return ctl.Response{}, fmt.Errorf("export dependency ref rewrite: %w", err)
			}
			if replacement := bundleRefReplacements[parentRef]; replacement != "" {
				parentRef = replacement
			}
		}
		if wantReferences {
			// Validate known report identities before quiescing the guest. The final
			// Store root has the same canonical fixed-size identity as this preview.
			if _, err := exportReferenceMetadata("manifest://"+strings.Repeat("0", 64), captureC0, beforeRefs); err != nil {
				return ctl.Response{}, fmt.Errorf("export reference preflight: %w", err)
			}
		}

	} else {
		frozenCapture, diffs, err = prepareSelectedCapture(ctx, req, opts, disks, receiver)
		if err != nil {
			return resp, err
		}
	}

	opts.memoryLogf = logf
	save, err := prepareCheckpointGroup(ctx, req, opts, disks, nil)
	if err != nil {
		return resp, err
	}
	defer func() {
		if save != nil && !save.committed.Load() {
			err = errors.Join(err, save.abort())
		}
	}()
	// The memory/Budget mutation barrier begins only after every predictable
	// output, admission, dependency, merge and C1-source check has completed.
	// From here through sink commit (and destroy/resume recovery), balloon and
	// memory.high lifecycle changes are serialized with the freeze point.
	if opts.usageSampler != nil {
		opts.usageSampler.Pause()
		defer func() {
			if !isTerminalCaptureError(err) && (err != nil || req.ResumeAfter) {
				opts.usageSampler.Resume()
			}
		}()
	}
	releaseMemoryBarrier := func() {}
	if memoryController != nil {
		releaseMemoryBarrier, err = memoryController.BeginSnapshot(ctx)
		if err != nil {
			return ctl.Response{}, fmt.Errorf("export: begin memory Budget barrier: %w", err)
		}
	}
	defer func() {
		if (err == nil || resp.AfterWrite != nil || resp.BeforeWrite != nil) && !req.ResumeAfter {
			return
		}
		releaseMemoryBarrier()
	}()
	previousMemoryHigh, memoryHighLock, err := liftVMMMemoryHigh(cgroupPath)
	if err != nil {
		return ctl.Response{}, fmt.Errorf("export: lift VMM memory.high: %w", err)
	}
	defer func() {
		if (err == nil || resp.AfterWrite != nil || resp.BeforeWrite != nil) && !req.ResumeAfter {
			return
		}
		_, restoreErr := restoreVMMMemoryHigh(cgroupPath, previousMemoryHigh)
		if restoreErr != nil {
			err = errors.Join(err, fmt.Errorf("export: restore VMM memory.high: %w", restoreErr))
		}
		if memoryHighLock != nil {
			err = errors.Join(err, memoryHighLock.Close())
		}
	}()
	if drainErr := opts.drainBeforeCapture(ctx, memoryHighLock, chExited, chProcess, forwarder, logf); drainErr != nil {
		return ctl.Response{}, fmt.Errorf("export: drain VMM memory.high throttles: %w", drainErr)
	}
	recoveryTerminated := false
	if forwarder != nil {
		forwarder.Pause()
		defer func() {
			if !recoveryTerminated && !isTerminalCaptureError(err) && (err != nil || req.ResumeAfter) {
				forwarder.Resume()
			}
		}()
	}
	if pinger != nil {
		if pauseErr := pinger.PauseContext(ctx); pauseErr != nil {
			pinger.Resume()
			return ctl.Response{}, fmt.Errorf("export: drain pinger before quiesce: %w", pauseErr)
		}
		defer func() {
			if !recoveryTerminated && !isTerminalCaptureError(err) && (err != nil || req.ResumeAfter) {
				pinger.Resume()
			}
		}()
	}
	client := &guestlink.HostClient{BasePath: filepath.Join(runDir, "vsock.sock"), Logf: logf}
	if pinger != nil && pinger.Client != nil {
		client = pinger.Client
	}
	guestRecoveryRequired := false
	failRecovery := func(recoveryErr error) error {
		if recoveryErr == nil {
			return nil
		}
		shutdownErr, terminal := terminateAfterCaptureRecoveryFailure(
			chSock, chProcess, chExited, opts.Cfg.CHApiDeadline(), logf)
		recoveryTerminated = terminal
		combined := errors.Join(recoveryErr, shutdownErr)
		if terminal {
			return &terminalCaptureError{err: combined}
		}
		return combined
	}
	reattach := func(reason string) error {
		if !guestRecoveryRequired {
			return nil
		}
		if reattachMUX == nil {
			return fmt.Errorf("export: cannot recover guest after %s: stdio MUX re-attach is unavailable", reason)
		}
		if reattachErr := reattachMUX(); reattachErr != nil {
			return fmt.Errorf("export: stdio MUX re-attach after %s: %w", reason, reattachErr)
		}
		logf("stdio MUX re-attached after %s", reason)
		guestRecoveryRequired = false
		opts.captureAttempt.recovered()
		return nil
	}
	_, guestRecoveryRequired, quiesceErr := opts.captureAttempt.quiesceForCapture(ctx, client, true, forwarder)
	if quiesceErr != nil {
		recoveryErr := failRecovery(reattach("failed quiesce"))
		return ctl.Response{}, errors.Join(fmt.Errorf("export quiesce: %w", quiesceErr), recoveryErr)
	}
	sinkOpen = false // snapshot.Export owns and closes the sink on every path.
	out, err := snapshot.Export(ctx, snapshot.ExportSources{
		CheckpointID: req.CheckpointID, FrozenCapture: frozenCapture, FrozenCheckpoint: save.frozenCheckpoint(opts),
		SandboxID: opts.SandboxID, APISock: chSock, CHApiDeadline: opts.Cfg.CHApiDeadline(),
		PortableConfig: captureC0, ParentSandboxRef: parentRef,
		Diffs: diffs, Quiescer: &allQuiescer{servers: servers}, Logf: logf,
		LocalCodec: opts.LocalCodec, LocalRequired: opts.LocalRequired, MergeBaseOpener: mergeBaseOpener,
	}, sink, req.ResumeAfter)
	if err != nil {
		if errors.Is(err, snapshot.ErrCaptureCommitted) && save != nil && save.committed.Load() {
			resp.BeforeWrite = frozenRetirement(opts.runtime, chProcess, memoryHighLock, releaseMemoryBarrier, chExited, logf)
			return resp, &terminalCaptureError{err: err}
		}
		if errors.Is(err, snapshot.ErrCaptureCommitted) && !req.ResumeAfter {
			resp.AfterWrite = sync.OnceFunc(func() {
				opts.runtime.markPhysicalRetirement()
				go destroyAfterSnapshot(chSock, chProcess, memoryHighLock, releaseMemoryBarrier, chExited, opts.Cfg.CHApiDeadline(), logf)
			})
			return resp, &terminalCaptureError{err: err}
		}
		return ctl.Response{}, errors.Join(err, failRecovery(reattach("failed export")))
	}

	if req.ResumeAfter {
		if reattachErr := reattach("resumed export"); reattachErr != nil {
			return ctl.Response{}, failRecovery(reattachErr)
		}
	}
	resp = ctl.Response{
		CheckpointID: req.CheckpointID,
		SandboxRef:   out.SandboxRef, SandboxPath: out.SandboxPath,
		DiskPath: out.DiskPath, DiskCheckpointPath: out.DiskCheckpointPath,
		DiskRefs: out.DataRefs, DiskPaths: out.DataPaths,
		WallclockFrozenMs: out.WallclockFrozenMs,
		WallclockPauseMs:  out.WallclockPauseMs, WallclockDumpMs: out.WallclockDumpMs,
	}
	if parsed, parseErr := manifest.ParseRef(out.SandboxRef); parseErr == nil && parsed.Scheme == manifest.RefSchemeManifest {
		resp.SandboxManifestKey = parsed.Path
	}
	if !req.ResumeAfter && save != nil {
		resp.BeforeWrite = frozenRetirement(opts.runtime, chProcess, memoryHighLock, releaseMemoryBarrier, chExited, logf)
	}
	if !req.ResumeAfter && save == nil {
		resp.AfterWrite = sync.OnceFunc(func() {
			opts.runtime.markPhysicalRetirement()
			go destroyAfterSnapshot(chSock, chProcess, memoryHighLock, releaseMemoryBarrier, chExited, opts.Cfg.CHApiDeadline(), logf)
		})
	}
	if wantReferences {
		resp.ExportReferences, err = exportReferenceMetadata(out.SandboxRef, out.PortableConfig, beforeRefs)
		if err != nil {
			return resp, fmt.Errorf("export reference report: %w", err)
		}
	}
	if err := context.Cause(ctx); err != nil {
		return resp, err
	}
	return resp, nil
}

func exportReferenceMetadata(root string, cfg *config.PortableSandboxConfig, before []string) (*ctl.ExportReferences, error) {
	result, err := artifact.NewSandboxPublishResult(root, cfg, before)
	if err != nil {
		return nil, err
	}
	report, err := result.Report()
	if err == nil {
		err = report.Validate(artifact.RoleSandbox)
	}
	if err != nil {
		return nil, err
	}
	return &ctl.ExportReferences{SandboxRefs: report.SandboxRefs, RemovedRefs: report.RemovedRefs}, nil
}

// handleSnapshotRequest executes one snapshot_request received via
// ctl.sock. Wraps pkg/snapshot.Take with the runtime state
// owned by Run. Ordinary capture and explicit checkpoint creation share the
// freeze barrier while retaining separate output and retirement contracts.
func handleSnapshotRequest(
	ctx context.Context,
	req ctl.Request,
	opts RunOptions,
	mfd *memory.Memfd,
	disks []SnapDiskRef, // writable diffs, logical order (root, then data disks)
	servers []*vhost.Server, // all vhost servers (quiesced together)
	chSock, runDir string,
	cgroupPath string,
	chExited <-chan struct{},
	chProcess processSignaler,
	pinger *guestlink.Pinger,
	forwarder *Forwarder, // gates new work, then drains host relays after guest quiesce; may be nil
	reattachMUX func() error, // re-establishes the stdio MUX after a resumed snapshot attempt; may be nil
	memoryController *resctl.MemoryController,
	logf func(string, ...any),
) (resp ctl.Response, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if req.Type == "" {
		req.Type = ctl.TypeSnapshotRequest
	}
	req = ctl.NormalizeCaptureRequest(req)
	if err := ctl.ValidateCaptureRequest(req); err != nil {
		return resp, err
	}
	req, err = prepareNamedCapture(req, opts, disks)
	if err != nil {
		return ctl.Response{}, err
	}
	opts.namedCheckpoint = req.CheckpointID != ""
	dropCaches := req.DropCachesEnabled()
	mergeRef := req.CheckpointID != "" || req.MergeRefEnabled()
	snapshotMode, err := captureMode(req, opts)
	if err != nil {
		return ctl.Response{}, err
	}
	// Finish every predictable request/artifact/directory check before pausing
	// forwards or the pinger and, critically, before asking the guest to freeze.
	if err := validateSandboxID(opts.SandboxID); err != nil {
		return ctl.Response{}, fmt.Errorf("snapshot: %w", err)
	}
	if opts.PortableConfig == nil {
		return ctl.Response{}, fmt.Errorf("snapshot: immutable C0 is unavailable")
	}

	if snapshotMode == ctl.SnapshotModeBundle && opts.ManifestCfg == nil {
		return ctl.Response{}, fmt.Errorf("bundle mode requires --manifest-config or MANIFEST_CONFIG")
	}
	if req.OutDir == "" {
		return ctl.Response{}, fmt.Errorf("capture requires an output directory")
	}
	if opts.Cfg == nil {
		return ctl.Response{}, errors.New("snapshot: runtime host configuration is unavailable")
	}
	if err := opts.PortableConfig.Validate(); err != nil {
		return ctl.Response{}, fmt.Errorf("snapshot: immutable C0: %w", err)
	}
	if opts.sentry == nil && (mfd == nil || mfd.Size() == 0) {
		return ctl.Response{}, errors.New("snapshot: memory backing is unavailable")
	}
	if strings.TrimSpace(chSock) == "" {
		return ctl.Response{}, errors.New("snapshot: Cloud Hypervisor API socket is unavailable")
	}
	if strings.TrimSpace(runDir) == "" {
		return ctl.Response{}, errors.New("snapshot: run directory is unavailable")
	}
	if reattachMUX == nil && (req.ResumeAfter || chProcess == nil) {
		return ctl.Response{}, errors.New("snapshot: stdio MUX re-attach is unavailable and capture recovery cannot be guaranteed")
	}
	if len(disks) != 1+len(opts.Cfg.Boot.Disks) {
		return ctl.Response{}, fmt.Errorf("snapshot: runtime disk count %d does not match configured disk count %d",
			len(disks), 1+len(opts.Cfg.Boot.Disks))
	}
	var bundleSink *snapshot.BundleSink
	var bundleAdmission store.WriteAdmission

	stagingDir := filepath.Join(runDir, "snap-stage")
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		return ctl.Response{}, fmt.Errorf("snapshot staging directory: %w", err)
	}
	defer os.RemoveAll(stagingDir)

	if err := ensureSnapshotDir(req.OutDir); err != nil {
		return ctl.Response{}, fmt.Errorf("snapshot output directory: %w", err)
	}

	sourceGuard, err := protectCaptureParents(ctx, opts, true)
	if err != nil {
		return ctl.Response{}, err
	}
	if sourceGuard != nil {
		defer func() { err = errors.Join(err, sourceGuard.Close()) }()
	}
	opts, diffs, diskMerged, mergeBaseOpener, err := prepareCheckpointDisks(ctx, opts, disks)
	if err != nil {
		return ctl.Response{}, fmt.Errorf("snapshot: checkpoint disks: %w", err)
	}
	prospectiveParentRef := ""
	if opts.SourceBinding != nil {
		prospectiveParentRef = opts.SourceBinding.SandboxRef
	}
	if err := validateNamedCaptureGraph(req.CheckpointID, opts.PortableConfig, prospectiveParentRef, diskMerged); err != nil {
		return ctl.Response{}, fmt.Errorf("snapshot: prospective C1: %w", err)
	}

	opts.memoryLogf = logf
	save, err := prepareCheckpointMemorySave(ctx, req, opts, mfd, runDir)
	if err != nil {
		return ctl.Response{}, err
	}
	defer func() {
		if save != nil && !save.committed.Load() {
			err = errors.Join(err, save.abort())
		}
	}()
	if save != nil {
		save, err = prepareCheckpointGroup(ctx, req, opts, disks, save)
		if err != nil {
			return resp, err
		}
	}
	var history *memoryHistory
	var memoryParents []string
	if save != nil {
		memoryParents = save.parents
		history = &memoryHistory{refs: save.external}
	} else {
		history, err = prepareMemoryHistory(ctx, opts, mergeRef, uint64(mfd.Size()))
	}
	if err != nil {
		return ctl.Response{}, fmt.Errorf("snapshot: memory history: %w", err)
	}
	defer func() { err = errors.Join(err, history.Close()) }()
	resultMemoryRefs := history.refs
	mergeMemory, memoryMergeBase := history.base != "", history.base
	memoryMergeBaseOpener := newMemoryMergeBaseOpener(opts)
	if mergeMemory {
		memoryMergeBaseOpener = func(context.Context, string) (fetch.Stream, error) { return history.memory, nil }
	}
	var (
		dependencyPlan        *snapshotBundlePlan
		bundleRefReplacements map[string]string
		dependencyPlanOpen    bool
	)
	defer func() {
		if dependencyPlanOpen {
			err = errors.Join(err, dependencyPlan.Close())
		}
	}()
	if snapshotMode == ctl.SnapshotModeBundle {
		bundleAdmission, err = opts.ManifestCfg.WriteAdmission(ctx)
		if err != nil {
			return ctl.Response{}, fmt.Errorf("snapshot Bundle admission: %w", err)
		}
		plan, planErr := prepareSnapshotBundlePlan(ctx, opts, resultMemoryRefs,
			diskMerged, req.OutDir, bundleAdmission)
		if planErr != nil {
			return ctl.Response{}, planErr
		}
		dependencyPlan = plan
		dependencyPlanOpen = true
		bundleSink, err = snapshot.NewPlannedBundleSink(req.OutDir, opts.SandboxID,
			opts.ManifestCfg, opts.CustomerKeyFn, bundleAdmission, plan.Refs(), logf)
		if err != nil {
			return ctl.Response{}, err
		}
	} else {
		dependencyPlan, err = prepareSnapshotDependencyPlan(ctx, opts, resultMemoryRefs,
			diskMerged, req.OutDir, store.WriteAdmission{}, false)
		if err != nil {
			return ctl.Response{}, err
		}
		dependencyPlanOpen = true
	}

	// Construct the sink before quiesce as well: malformed manifest/store
	// configuration must not be discovered only after the guest is frozen.
	var sink snapshot.ArtifactSink
	if bundleSink != nil {
		sink = bundleSink
	} else {
		sink = snapshot.NewFileSink(req.OutDir, opts.SandboxID, opts.LocalCodec, opts.LocalRequired, logf)
	}
	sinkOpen := true
	defer func() {
		if sinkOpen {
			err = errors.Join(err, sink.Close())
		}
	}()
	if bundleSink != nil {
		bundleRefReplacements, err = dependencyPlan.Ingest(ctx, bundleSink, logf)
	} else {
		bundleRefReplacements, err = dependencyPlan.Emit(ctx, sink, logf)
	}
	planCloseErr := dependencyPlan.Close()
	dependencyPlanOpen = false
	if err != nil || planCloseErr != nil {
		return ctl.Response{}, fmt.Errorf("snapshot dependencies: %w", errors.Join(err, planCloseErr))
	}

	cfg := opts.Cfg
	var historicalRef string
	if history.historical != nil {
		historicalSource, _, buildErr := snapshot.BuildCaptureSource(ctx, sink, history.memory, nil, history.configJSON, history.stateJSON, history.snapshotConfig, history.fullMemory, history.fullMemory, history.proofCandidates, logf)
		if buildErr != nil {
			return ctl.Response{}, buildErr
		}
		var writeErr error
		historicalRef, _, writeErr = sink.AbsorbSnapshot(ctx, historicalSource)
		if closeErr := history.Close(); writeErr != nil || closeErr != nil {
			return ctl.Response{}, errors.Join(writeErr, closeErr)
		}
	}
	captureC0 := opts.PortableConfig
	captureMemoryRefs := append([]string(nil), resultMemoryRefs...)
	captureParentSandboxRef := ""
	if opts.SourceBinding != nil {
		captureParentSandboxRef = opts.SourceBinding.SandboxRef
	}
	if len(bundleRefReplacements) != 0 {
		captureC0, err = opts.PortableConfig.RewriteDiskArtifactRefs(bundleRefReplacements)
		if err != nil {
			return ctl.Response{}, fmt.Errorf("snapshot dependency ref rewrite: %w", err)
		}
		if replacement := bundleRefReplacements[captureParentSandboxRef]; replacement != "" {
			captureParentSandboxRef = replacement
		}
		for i := range captureMemoryRefs {
			if replacement := bundleRefReplacements[captureMemoryRefs[i]]; replacement != "" {
				captureMemoryRefs[i] = replacement
			}
		}
	}
	if historicalRef != "" {
		captureMemoryRefs = append([]string{historicalRef}, captureMemoryRefs...)
	}
	if err := validateProspectiveMemoryConfig(captureMemoryRefs); err != nil {
		return ctl.Response{}, fmt.Errorf("snapshot: rewritten memory config: %w", err)
	}
	sandboxID := opts.SandboxID
	if opts.usageSampler != nil {
		opts.usageSampler.Pause()
		defer func() {
			if !isTerminalCaptureError(err) && (err != nil || req.ResumeAfter) {
				opts.usageSampler.Resume()
			}
		}()
	}

	// Every predictable output, admission, dependency, merge and provenance
	// check has completed. Hold the memory/Budget mutation barrier only for the
	// actual freeze/capture/commit window and ordered destroy/resume recovery.
	releaseMemoryBarrier := func() {}
	if memoryController != nil {
		var barrierErr error
		releaseMemoryBarrier, barrierErr = memoryController.BeginSnapshot(ctx)
		if barrierErr != nil {
			return ctl.Response{}, fmt.Errorf("snapshot: begin memory Budget barrier: %w", barrierErr)
		}
	}
	defer func() {
		// Successful destroy mode transfers the barrier to
		// destroyAfterSnapshot, which retains it until CH exits.
		if (err == nil || save != nil && save.committed.Load()) && !req.ResumeAfter {
			return
		}
		releaseMemoryBarrier()
	}()

	guestRecoveryRequired := false
	recoveryTerminated := false
	reattachRunningGuest := func(reason string) error {
		if !guestRecoveryRequired {
			return nil
		}
		if reattachMUX == nil {
			return fmt.Errorf("snapshot: cannot recover guest after %s: stdio MUX re-attach is unavailable", reason)
		}
		if reattachErr := reattachMUX(); reattachErr != nil {
			return fmt.Errorf("snapshot: stdio MUX re-attach after %s: %w", reason, reattachErr)
		}
		logf("stdio MUX re-attached after %s", reason)
		guestRecoveryRequired = false
		opts.captureAttempt.recovered()
		return nil
	}
	failRecovery := func(recoveryErr error) error {
		if recoveryErr == nil {
			return nil
		}
		if opts.sentry != nil {
			recoveryTerminated = true
			return &terminalCaptureError{err: errors.Join(recoveryErr, opts.sentry.destroy())}
		}
		shutdownErr, terminal := terminateAfterCaptureRecoveryFailure(
			chSock, chProcess, chExited, opts.Cfg.CHApiDeadline(), logf)
		recoveryTerminated = terminal
		combined := errors.Join(recoveryErr, shutdownErr)
		if terminal {
			return &terminalCaptureError{err: combined}
		}
		return combined
	}
	previousMemoryHigh, memoryHighLock, liftErr := liftVMMMemoryHigh(cgroupPath)
	if liftErr != nil {
		return ctl.Response{}, fmt.Errorf("snapshot: lift VMM memory.high: %w", liftErr)
	}
	if previousMemoryHigh != nil && strings.TrimSpace(string(previousMemoryHigh)) != "max" {
		logf("snapshot: lifted VMM memory.high for quiesce/pause/snapshot lifecycle")
	}
	defer func() {
		// Successful destroy mode leaves CH paused and keeps memory.high lifted
		// until destroyAfterSnapshot completes its ordered VMM shutdown. Every
		// running/error path restores enforcement before returning.
		if (err == nil || save != nil && save.committed.Load()) && !req.ResumeAfter {
			return
		}
		restored, restoreErr := restoreVMMMemoryHigh(cgroupPath, previousMemoryHigh)
		if restoreErr != nil {
			err = errors.Join(err, fmt.Errorf("snapshot: restore VMM memory.high: %w", restoreErr))
		} else if restored {
			logf("snapshot: restored VMM memory.high after lifecycle operation")
		}
		if memoryHighLock != nil {
			if closeErr := memoryHighLock.Close(); closeErr != nil {
				err = errors.Join(err, fmt.Errorf("snapshot: release VMM memory.high lifecycle lock: %w", closeErr))
			}
		}
	}()
	if drainErr := opts.drainBeforeCapture(ctx, memoryHighLock, chExited, chProcess, forwarder, logf); drainErr != nil {
		return ctl.Response{}, fmt.Errorf("snapshot: drain VMM memory.high throttles: %w", drainErr)
	}
	dropCachesResult := proto.DropCachesUnknown
	guestQuiesced := false

	// Quiesce sequence (docs/runtime.md#capture-barrier, docs/guest-abi.md#quiesce):
	// pause the ping ticker, then `quiesce` → the guest does sync +
	// drop_caches, stops reading the app's stdout/stderr (pty), runs the
	// graceful MUX_CLOSE handshake on the stdio MUX (the host's mux.Session
	// auto-replies MUX_CLOSE_ACK), then replies `quiesced`. quiesced ⇒
	// the MUX is closed + the app is blocked + the guest is in a clean
	// state — safe to /vm.pause via snapshot.Take. Failure after dispatch
	// requires reattachment before we can serve the original VM again.
	//
	// On the --resume path, snapshot.Take resumes CH but the MUX stays
	// closed; reattachMUX (below, after Take) `attach`es a fresh one so the
	// running app's stdio flows again. On the destroy path (resume_after=
	// false) we instead tear the VMM down once this response has flushed —
	// that is what makes `sandbox-ctl run` return (docs/runtime.md#capture-barrier).
	// Gate new port-forward/exec work before asking the guest to quiesce, without
	// perturbing admitted transports. The guest owns the authoritative
	// reverse-channel close; after `quiesced`, Drain joins the host handlers so
	// no teardown can race /vm.pause. Resume mirrors the pinger: stay paused only
	// on the success + destroy path.
	if forwarder != nil {
		forwarder.Pause()
		defer func() {
			if recoveryTerminated {
				return
			}
			if (err == nil || save != nil && save.committed.Load()) && !req.ResumeAfter {
				return
			}
			forwarder.Resume()
		}()
	}
	if pinger != nil {
		if pauseErr := pinger.PauseContext(ctx); pauseErr != nil {
			pinger.Resume()
			return ctl.Response{}, fmt.Errorf("snapshot: drain pinger before quiesce: %w", pauseErr)
		}
		// Resume on the way out UNLESS this is the success + destroy
		// path: there the VM stays paused while destroyAfterSnapshot
		// tears it down, so a resumed pinger only spews misleading
		// `ping ... i/o timeout` lines against a paused/dying VM. On
		// error (sandbox keeps running) or --resume (sandbox resumed),
		// the pinger must come back.
		defer func() {
			if recoveryTerminated {
				return
			}
			if (err == nil || save != nil && save.committed.Load()) && !req.ResumeAfter {
				return
			}
			pinger.Resume()
		}()
	}
	client := &guestlink.HostClient{BasePath: filepath.Join(runDir, "vsock.sock"), Logf: logf}
	if pinger != nil && pinger.Client != nil {
		client = pinger.Client
	}
	result, guestRecoveryRequired, qerr := opts.captureAttempt.quiesceForCapture(ctx, client, !dropCaches, forwarder)
	if qerr != nil {
		operationErr := fmt.Errorf("quiesce: %w", qerr)
		logf("quiesce: %v (aborting snapshot)", operationErr)
		return ctl.Response{}, errors.Join(operationErr, failRecovery(reattachRunningGuest("failed quiesce")))
	}
	dropCachesResult = result
	guestQuiesced = true
	logf("quiesce: guest acked (drop_caches=%s, MUX + forwards closed), proceeding to /vm.pause", result)
	// Record the last guest observation together with one exact CH target/current
	// pair at the freeze boundary. BeginSnapshot still holds the balloon mutation
	// gate, and a successful guest quiesce has already stopped the application;
	// the following snapshot.Take is the first operation allowed to pause CH.
	var sentryBudget uint64
	if memoryController != nil {
		freeze, captureErr := memoryController.CaptureState(ctx)
		if captureErr != nil {
			logf("snapshot: freeze memory observation unavailable: %v", captureErr)
		} else {
			sentryBudget = freeze.TargetBudget
			logf("snapshot: freeze memory MemAvailable=%d Cached=%d BalloonTarget=%d BalloonCurrent=%d TargetBudget=%d CurrentBudget=%d ObservedBudget=%d Reservation=%d report=%d/%d",
				freeze.GuestMemAvailable, freeze.GuestCached, freeze.BalloonTarget,
				freeze.BalloonCurrent, freeze.TargetBudget, freeze.CurrentBudget,
				freeze.ObservedBudget, freeze.Reservation, freeze.ReportEpoch, freeze.ReportSeq)
		}
	}

	// Pick the sink. --output writes sparse, content-addressed local files;
	// bundle mode writes a local Bundle. Take streams the
	// multi-GiB memory + overlay straight to the sink — only CH's tiny
	// config.json/state.json transit the /run tmpfs staging dir.
	// Per-disk diff list (root, then data disks) for Take. Restored from a LOCAL
	// artifact ⇒ MERGE this run's resident delta onto the parent local layer
	// (replace the next-newest layer, not stack) for either local carrier;
	// E/C1 drops that direct parent to match. Cold/manifest parents stack.
	src := snapshot.Sources{
		CaptureMemory:    opts.captureMemory,
		MemoryWorkingSet: !mergeRef,
		CheckpointID:     req.CheckpointID,
		Context:          ctx,
		SandboxID:        sandboxID,
		APISock:          chSock,
		MemoryLayout:     opts.memoryLayout,

		Diffs:                 diffs,
		PortableConfig:        captureC0,
		MemoryFromRefs:        captureMemoryRefs,
		StagingDir:            stagingDir,
		CHApiDeadline:         cfg.CHApiDeadline(),
		Quiescer:              &allQuiescer{servers: servers},
		Logf:                  logf,
		LocalCodec:            opts.LocalCodec,
		LocalRequired:         opts.LocalRequired,
		MergeBaseOpener:       mergeBaseOpener,
		MemoryMergeBaseOpener: memoryMergeBaseOpener,
		MemoryFallbackBase:    history.fullMemory,
		MemoryProofCandidates: history.proofCandidates,
	}
	var prepared *gvisorstate.Capture
	if s := opts.sentry; s != nil {
		capacity, capErr := cfg.CapacityMemoryBytes()
		if capErr != nil || sentryBudget == 0 || save == nil || save.group == nil {
			return resp, errors.Join(errors.New("gvisor: missing capture budget or group"), capErr, failRecovery(reattachRunningGuest("capture precondition")))
		}
		prepared, err = s.prepareCapture(ctx, save, &src, sentryBudget, cfg.Resources.Capacity.CPU, capacity)
		if err != nil {
			if errors.Is(err, gvisorstate.ErrIndeterminate) {
				return resp, failRecovery(err)
			}
			if abortErr := s.abortCapture(prepared); abortErr != nil {
				return resp, failRecovery(errors.Join(err, abortErr))
			}
			return resp, errors.Join(err, failRecovery(reattachRunningGuest("prepare capture")))
		}
	} else {
		src.MemfdFD = mfd.FD()
		src.MemfdSize = int64(mfd.Size())
	}
	src.ParentSandboxRef = captureParentSandboxRef
	if !mergeMemory {
		src.MemoryFallbackBase = nil
		src.MemoryProofCandidates = nil
	}
	if mergeMemory {
		src.MergeBaseSnapshot = memoryMergeBase
	}
	if save != nil {
		src.FrozenMemory = save.capture(opts, memoryParents, !mergeRef)
		src.FrozenCheckpoint = save.frozenCheckpoint(opts)
	}
	sinkOpen = false // snapshot.Take owns and closes the sink on every path.
	out, err := snapshot.Take(src, sink, req.ResumeAfter)
	if err != nil && errors.Is(err, snapshot.ErrFrozenMemoryCommitted) {
		return ctl.Response{BeforeWrite: frozenRetirement(opts.runtime, chProcess, memoryHighLock, releaseMemoryBarrier, chExited, logf)}, &terminalCaptureError{err: err}
	}
	if err != nil {
		if prepared != nil {
			if abortErr := opts.sentry.abortCapture(prepared); abortErr != nil {
				return resp, failRecovery(errors.Join(err, abortErr))
			}
		}
		// SendQuiesce closes the old MUX and freezes the application. Take
		// restores the VM/backend state on failure; reattach completes the
		// guest-side recovery and thaws the application before we return.
		if guestQuiesced {
			return ctl.Response{}, errors.Join(err, failRecovery(reattachRunningGuest("failed snapshot")))
		}
		return ctl.Response{}, err
	}

	// --resume: Take has resumed CH, but the guest closed the stdio MUX
	// during quiesce. Re-establish it before reporting success: attach_ack is
	// also the guest's thaw boundary. Do this before any upload work so the app,
	// which is
	// already running again, isn't blocked on a full stdout pipe for long.
	if req.ResumeAfter {
		if reattachErr := reattachRunningGuest("snapshot"); reattachErr != nil {
			return ctl.Response{}, failRecovery(reattachErr)
		}
	}

	resp = ctl.Response{
		CheckpointID:      req.CheckpointID,
		MemorySize:        out.MemorySize,
		MemoryResident:    out.MemoryResident,
		WallclockFrozenMs: out.WallclockFrozenMs,
		WallclockPauseMs:  out.WallclockPauseMs,
		WallclockDumpMs:   out.WallclockDumpMs,
		DropCachesResult:  dropCachesResult,
		SnapshotRef:       out.SnapshotRef,
		SandboxRef:        out.SandboxRef,
		SandboxPath:       out.SandboxPath,
	}
	if !req.ResumeAfter {
		if save != nil {
			resp.BeforeWrite = frozenRetirement(opts.runtime, chProcess, memoryHighLock, releaseMemoryBarrier, chExited, logf)
		} else {
			resp.AfterWrite = sync.OnceFunc(func() {
				opts.runtime.markPhysicalRetirement()
				go destroyAfterSnapshot(chSock, chProcess, memoryHighLock, releaseMemoryBarrier, chExited, opts.Cfg.CHApiDeadline(), logf)
			})
		}
	}
	if cause := context.Cause(ctx); cause != nil {
		return resp, cause
	}
	// Keep the established overlay_* response fields populated for current
	// callers. Their value is now the committed Sandbox E; the disk graph is
	// carried exclusively by E.sandbox.runtime.cfg.

	resp.SnapshotPath = out.SnapshotPath
	resp.OverlayPath = out.SandboxPath
	resp.OverlayRef = out.SandboxRef
	return resp, nil

}

// terminateAfterCaptureRecoveryFailure is the fail-safe for a resumed
// capture whose guest MUX cannot be reattached even after the idempotent
// attach retry. Keeping a VM alive in that state would leave the app cgroup
// frozen (or running without its stdio transport), so terminate it while the
// capture's memory/Budget and memory.high lifecycle guards are still held.
// terminal reports whether teardown was initiated; callers use it to keep the
// capture gate closed and avoid restarting pinger/forward activity.
func terminateAfterCaptureRecoveryFailure(
	chSock string,
	chProcess processSignaler,
	chExited <-chan struct{},
	respDeadline time.Duration,
	logf func(string, ...any),
) (retErr error, terminal bool) {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	if chProcess == nil && chExited == nil {
		return errors.New("capture recovery failed and no Cloud Hypervisor lifecycle handle is available"), false
	}
	terminal = true
	shutdownErr := (chapi.Client{Sock: chSock, RespDeadline: respDeadline}).ShutdownVMM()
	if shutdownErr == nil {
		logf("capture recovery failed — requested VMM shutdown")
	} else {
		logf("capture recovery failed — vmm.shutdown: %v", shutdownErr)
		if chProcess == nil {
			retErr = errors.Join(retErr, errors.New("capture recovery teardown cannot signal Cloud Hypervisor"))
		} else if signalErr := chProcess.Signal(syscall.SIGTERM); signalErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("capture recovery SIGTERM fallback: %w", signalErr))
		} else {
			logf("capture recovery failed — sent SIGTERM fallback")
		}
	}
	if chExited == nil {
		return retErr, terminal
	}
	waitForExit := func(duration time.Duration) bool {
		timer := time.NewTimer(duration)
		defer timer.Stop()
		select {
		case <-chExited:
			return true
		case <-timer.C:
			return false
		}
	}
	if waitForExit(chShutdownGrace) {
		return retErr, terminal
	}
	if chProcess == nil {
		return errors.Join(retErr, fmt.Errorf("Cloud Hypervisor did not exit within %s and no process signaler is available", chShutdownGrace)), terminal
	}
	if signalErr := chProcess.Signal(syscall.SIGKILL); signalErr != nil {
		retErr = errors.Join(retErr, fmt.Errorf("capture recovery SIGKILL after %s: %w", chShutdownGrace, signalErr))
	} else {
		logf("capture recovery failed — sent SIGKILL after %s", chShutdownGrace)
	}
	if !waitForExit(chShutdownGrace) {
		retErr = errors.Join(retErr, fmt.Errorf("Cloud Hypervisor did not exit within %s after SIGKILL", chShutdownGrace))
	}
	return retErr, terminal
}

// destroyAfterSnapshot tears the VMM down (PUT /api/v1/vmm.shutdown) so
// the `sandbox-ctl run` process owning this ctl.sock returns. Run on a
// goroutine on the resume_after=false ("destroy") path only after the ctl
// response write completes or fails. No timer substitutes for that boundary. The
// memory.high lifecycle lock and balloon mutation barrier remain held until CH
// exits, including when the shutdown request itself fails. Errors are only
// logged — the sandbox is being torn down regardless.
func destroyAfterSnapshot(
	chSock string,
	chProcess processSignaler,
	memoryHighLock *os.File,
	releaseMemoryBarrier func(),
	chExited <-chan struct{},
	respDeadline time.Duration,
	logf func(string, ...any),
) {
	destroyAfterSnapshotWithBounds(chSock, chProcess, memoryHighLock, releaseMemoryBarrier,
		chExited, respDeadline, chShutdownGrace, logf)
}

func destroyAfterSnapshotWithBounds(
	chSock string,
	chProcess processSignaler,
	memoryHighLock *os.File,
	releaseMemoryBarrier func(),
	chExited <-chan struct{},
	respDeadline, exitGrace time.Duration,
	logf func(string, ...any),
) {
	if releaseMemoryBarrier != nil {
		defer releaseMemoryBarrier()
	}
	if memoryHighLock != nil {
		defer func() {
			if err := memoryHighLock.Close(); err != nil {
				logf("snapshot: destroy mode — release VMM memory.high lifecycle lock: %v", err)
			}
		}()
	}
	shutdownErr := (chapi.Client{Sock: chSock, RespDeadline: respDeadline}).ShutdownVMM()
	if shutdownErr != nil {
		logf("snapshot: destroy mode — vmm.shutdown: %v", shutdownErr)
		if chProcess != nil {
			if signalErr := chProcess.Signal(syscall.SIGTERM); signalErr != nil {
				logf("snapshot: destroy mode — SIGTERM fallback: %v", signalErr)
			} else {
				logf("snapshot: destroy mode — sent SIGTERM fallback")
			}
		}
	} else {
		logf("snapshot: destroy mode — VMM shutdown requested")
	}
	if chExited == nil {
		return
	}
	waitForExit := func() bool {
		timer := time.NewTimer(exitGrace)
		defer timer.Stop()
		select {
		case <-chExited:
			return true
		case <-timer.C:
			return false
		}
	}
	if waitForExit() {
		return
	}
	if chProcess != nil {
		if signalErr := chProcess.Signal(syscall.SIGKILL); signalErr != nil {
			logf("snapshot: destroy mode — SIGKILL after %s: %v", exitGrace, signalErr)
		} else {
			logf("snapshot: destroy mode — sent SIGKILL after %s", exitGrace)
		}
	} else {
		logf("snapshot: destroy mode — CH still running after %s and process signaler is unavailable", exitGrace)
		return
	}
	if !waitForExit() {
		logf("snapshot: destroy mode — CH exit was not observed within %s after SIGKILL; releasing lifecycle guards", exitGrace)
	}
}

func ensureSnapshotDir(dir string) error {
	if dir == "" {
		return fmt.Errorf("empty path")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return errors.New("path must be a real directory, not a symlink or non-directory")
	}
	dirFD, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	if err := unix.Close(dirFD); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".snapshot-write-check-*")
	if err != nil {
		return err
	}
	name := f.Name()
	if err := f.Close(); err != nil {
		_ = os.Remove(name)
		return err
	}
	return os.Remove(name)
}

type artifactDependencyRole uint8

const (
	dependencyDiskLayer artifactDependencyRole = iota
	dependencyRootImage
	dependencyMemorySnapshot
	dependencyPureBlock
)

func (r artifactDependencyRole) String() string {
	switch r {
	case dependencyDiskLayer:
		return "disk layer"
	case dependencyPureBlock:
		return "pure block layer"
	case dependencyRootImage:
		return "root image"
	case dependencyMemorySnapshot:
		return "memory Snapshot"
	default:
		return "unknown dependency"
	}
}

type artifactDependency struct {
	raw  string
	role artifactDependencyRole
}

type dependencyPlanImport struct {
	raw    string
	label  string
	role   artifactDependencyRole
	stream fetch.Stream
}

type dependencyPlanCopy struct {
	raw    string
	label  string
	key    store.ContentKey
	reader *manifestbundle.Reader
	stream fetch.Stream
}

// snapshotBundlePlan is also used for local and direct-Manifest dependency
// materialization. The historical name is kept private to avoid widening the
// lifecycle API. Every selected stream is opened and validated before guest
// quiesce; Emit then writes leaves through the same role-specific sink used by
// E/S capture, except existing directory leaves retain their own carrier.
type snapshotBundlePlan struct {
	directory    string
	options      RunOptions
	admission    store.WriteAdmission
	refs         []string
	replacements map[string]string
	imports      []dependencyPlanImport
	copies       []dependencyPlanCopy
	beforeRefs   []string
	closed       bool
}

// SandboxDependencyPlan is the narrow two-phase dependency closure used by
// image-to-Sandbox-E assembly. Planning opens and validates every explicit disk ref;
// Bundle callers can then create their writer with the final refs list before
// emitting any metadata. It is intentionally specific to the Sandbox graph.
type SandboxDependencyPlan struct{ plan *snapshotBundlePlan }

func PrepareSandboxDependencyPlan(ctx context.Context, opts RunOptions, diskMerged []bool, outputDir string, admission store.WriteAdmission, bundleTarget bool, reportReferences ...bool) (*SandboxDependencyPlan, error) {
	plan, err := prepareSnapshotDependencyPlan(ctx, opts, nil, diskMerged, outputDir, admission, bundleTarget, reportReferences...)
	if err != nil {
		return nil, err
	}
	return &SandboxDependencyPlan{plan: plan}, nil
}

// OriginalRefs returns only the actual sources selected during this plan. It
// is populated when reference reporting was requested, never from Bundle.Refs.
func (p *SandboxDependencyPlan) OriginalRefs() []string {
	if p == nil || p.plan == nil {
		return nil
	}
	return append([]string(nil), p.plan.beforeRefs...)
}

func (p *SandboxDependencyPlan) Refs() []string {
	if p == nil {
		return nil
	}
	return p.plan.Refs()
}

func (p *SandboxDependencyPlan) Emit(ctx context.Context, sink snapshot.ArtifactSink, logf func(string, ...any)) (map[string]string, error) {
	if p == nil || p.plan == nil {
		return nil, errors.New("Sandbox dependency plan is unavailable")
	}
	if bundleSink, ok := sink.(*snapshot.BundleSink); ok {
		return p.plan.Ingest(ctx, bundleSink, logf)
	}
	return p.plan.Emit(ctx, sink, logf)
}

func (p *SandboxDependencyPlan) Close() error {
	if p == nil || p.plan == nil {
		return nil
	}
	return p.plan.Close()
}

func (p *snapshotBundlePlan) Refs() []string {
	if p == nil {
		return nil
	}
	return append([]string(nil), p.refs...)
}

func (p *snapshotBundlePlan) Ingest(ctx context.Context, sink *snapshot.BundleSink, logf func(string, ...any)) (map[string]string, error) {
	if p == nil || sink == nil {
		return nil, fmt.Errorf("snapshot Bundle plan or sink is unavailable")
	}
	if sink.Admission() != p.admission {
		return nil, fmt.Errorf("snapshot Bundle plan admission changed before ingest")
	}
	return p.emit(ctx, sink, logf)
}

func (p *snapshotBundlePlan) Emit(ctx context.Context, sink snapshot.ArtifactSink, logf func(string, ...any)) (map[string]string, error) {
	if p == nil || sink == nil {
		return nil, fmt.Errorf("artifact dependency plan or sink is unavailable")
	}
	if len(p.copies) != 0 {
		return nil, errors.New("artifact dependency plan requires a Bundle sink for exact Manifest copies")
	}
	return p.emit(ctx, sink, logf)
}

func (p *snapshotBundlePlan) emit(ctx context.Context, sink snapshot.ArtifactSink, logf func(string, ...any)) (result map[string]string, retErr error) {
	// New E/S payloads still belong to the capture sink. Existing leaves have
	// independent carriers and use the shared directory publisher.
	var publisher *artifact.Publisher
	var storage *artifact.ProcessStorage
	defer func() {
		if publisher != nil {
			retErr = errors.Join(retErr, publisher.Close())
		}
		if storage != nil {
			retErr = errors.Join(retErr, storage.Close())
		}
		if retErr != nil {
			result = nil
		}
	}()
	directoryTarget := false
	switch sink.(type) {
	case *snapshot.FileSink, *snapshot.BundleSink, *snapshot.CheckpointBundleSink:
		directoryTarget = true
	}
	if directoryTarget && len(p.imports) != 0 {
		var err error
		storage, err = borrowRunStorage(p.options)
		if err != nil {
			return nil, err
		}
		publisher, err = artifact.NewDirectoryPublisher(storage, p.directory, p.options.RefLocations, logf)
		if err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if bundleSink, ok := sink.(*snapshot.BundleSink); ok {
		for index := range p.copies {
			item := &p.copies[index]
			copyErr := bundleSink.CopyManifestFromBundle(ctx, item.key, item.reader)
			closeErr := item.stream.Close()
			item.stream = nil
			if copyErr != nil || closeErr != nil {
				return nil, errors.Join(copyErr, closeErr)
			}
			ref := "manifest://" + manifest.HexKey(item.key)
			p.replacements[item.raw] = ref
			if logf != nil {
				logf("bundle: copied %s Manifest %s", item.label, manifest.HexKey(item.key))
			}
		}
	}
	for index := range p.imports {
		item := &p.imports[index]
		if item.stream == nil {
			continue
		}
		var ref string
		var absorbErr error
		if publisher != nil {
			writer := publisher
			var role artifact.LogicalRole
			switch item.role {
			case dependencyMemorySnapshot:
				role = artifact.RoleSnapshot
				// A generated memory lower has no file format to inherit.
				// Give it the destination policy without changing disk imports.
				switch sink.(type) {
				case *snapshot.BundleSink, *snapshot.CheckpointBundleSink:
					writer, absorbErr = publisher.WithMode(ctl.SnapshotModeBundle)
				}
			case dependencyDiskLayer, dependencyPureBlock:
				role = artifact.RoleOverlay
			case dependencyRootImage:
				role = artifact.RoleImage
			default:
				absorbErr = fmt.Errorf("unsupported dependency role %d", item.role)
			}
			if absorbErr == nil {
				ref, absorbErr = writer.PublishLayer(ctx, role, item.stream)
			}
		} else {
			switch item.role {
			case dependencyMemorySnapshot:
				ref, _, absorbErr = sink.AbsorbSnapshot(ctx, item.stream)
			case dependencyDiskLayer, dependencyPureBlock:
				ref, _, absorbErr = sink.AbsorbOverlaySource(ctx, item.stream)
			case dependencyRootImage:
				ref, _, absorbErr = sink.AbsorbImageSource(ctx, item.stream)
			default:
				absorbErr = fmt.Errorf("unsupported dependency role %d", item.role)
			}
		}
		closeErr := item.stream.Close()
		item.stream = nil
		if absorbErr != nil || closeErr != nil {
			return nil, errors.Join(absorbErr, closeErr)
		}
		p.replacements[item.raw] = ref
		if logf != nil {
			logf("artifact: collected %s as %s", item.label, ref)
		}
	}
	return cloneStringMap(p.replacements), nil
}

func (p *snapshotBundlePlan) Close() error {
	if p == nil || p.closed {
		return nil
	}
	p.closed = true
	var closeErr error
	for index := range p.imports {
		if p.imports[index].stream != nil {
			closeErr = errors.Join(closeErr, p.imports[index].stream.Close())
			p.imports[index].stream = nil
		}
	}
	for index := range p.copies {
		if p.copies[index].stream != nil {
			closeErr = errors.Join(closeErr, p.copies[index].stream.Close())
			p.copies[index].stream = nil
		}
	}
	return closeErr
}

func cloneStringMap(source map[string]string) map[string]string {
	cloned := make(map[string]string, len(source))
	for key, value := range source {
		cloned[key] = value
	}
	return cloned
}

func prepareSnapshotBundlePlan(
	ctx context.Context,
	opts RunOptions,
	memoryFromRefs []string,
	diskMerged []bool,
	outputDir string,
	admission store.WriteAdmission,
) (_ *snapshotBundlePlan, retErr error) {
	return prepareSnapshotDependencyPlan(ctx, opts, memoryFromRefs, diskMerged, outputDir, admission, true)
}

func prepareSnapshotDependencyPlan(
	ctx context.Context,
	opts RunOptions,
	memoryFromRefs []string,
	diskMerged []bool,
	outputDir string,
	admission store.WriteAdmission,
	bundleTarget bool,
	reportReferences ...bool,
) (_ *snapshotBundlePlan, retErr error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	logicalRefs, err := snapshotLayerDependencies(opts, memoryFromRefs, diskMerged)
	if err != nil {
		return nil, err
	}

	plan := &snapshotBundlePlan{directory: outputDir, options: opts, admission: admission, replacements: make(map[string]string)}
	wantReferences := len(reportReferences) != 0 && reportReferences[0]
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, plan.Close())
		}
	}()
	knownPaths := bundleKnownRefPaths(opts)
	pureRefs := make(map[string]bool)
	for _, d := range logicalRefs {
		if d.role == dependencyPureBlock {
			pureRefs[d.raw] = true
		}
	}
	seenLogical := make(map[string]artifactDependencyRole, len(logicalRefs))
	for index := len(logicalRefs) - 1; index >= 0; index-- {
		dependency := logicalRefs[index]
		raw := dependency.raw
		if dependency.role == dependencyDiskLayer && pureRefs[raw] {
			dependency.role = dependencyPureBlock
		}
		if previous, seen := seenLogical[raw]; seen {
			if previous != dependency.role {
				return nil, fmt.Errorf("artifact dependency %q is used as both %s and %s", raw, previous, dependency.role)
			}
			continue
		}
		seenLogical[raw] = dependency.role
		var original string
		var selected *string
		if wantReferences {
			selected = &original
		}
		stream, reader, key, label, err := openSnapshotDependency(ctx, dependency, opts, knownPaths, outputDir, selected)
		if err != nil {
			return nil, err
		}
		if wantReferences && original != "" {
			plan.beforeRefs = append(plan.beforeRefs, original)
		}
		origin := carrier.Of(stream)
		if reader != nil {
			origin = carrier.Info{Format: "bundle", Exact: &carrier.ExactManifest{Reader: reader, Key: key}}
		}
		prepared, transformed, err := prepareSnapshotDependencyStream(ctx, stream, dependency.role, opts)
		if err != nil {
			return nil, fmt.Errorf("prepare %s %q: %w", dependency.role, raw, err)
		}
		if opts.namedCheckpoint && dependency.role != dependencyMemorySnapshot {
			// A DIFF binds the original immutable content identities. Preserve
			// carriers, including E tails and tarstream-vs-Manifest hash domains.
			if err := prepared.Close(); err != nil {
				return nil, err
			}
			preserved, err := preserveNamedCheckpointDependency(ctx, dependency, opts, knownPaths, outputDir)
			if err != nil {
				return nil, err
			}
			if preserved != raw {
				plan.replacements[raw] = preserved
			}
			continue
		}
		portable, retain, err := portableSnapshotDependencyRef(ctx, dependency, reader, opts)
		if err == nil && !retain && !bundleTarget {
			portable, retain, err = retainedCheckpointDependency(ctx, dependency, opts, outputDir)
		}
		if err != nil {
			return nil, errors.Join(fmt.Errorf("retain %s %q: %w", dependency.role, raw, err), prepared.Close())
		}
		if dependency.role == dependencyMemorySnapshot && transformed {
			// A named location does not make a node-local descriptor portable.
			// The prepared memory view owns the payload provenance. The small
			// descriptor's format and manifest identity do not describe this S.
			origin = carrier.Of(prepared)
			retain = false
		}
		if retain {
			if err := prepared.Close(); err != nil {
				return nil, fmt.Errorf("close retained %s %q: %w", dependency.role, raw, err)
			}
			if portable != raw {
				plan.replacements[raw] = portable
			}
			continue
		}
		if bundleTarget && reader != nil && reader.Admission() == admission && !transformed {
			plan.copies = append(plan.copies, dependencyPlanCopy{
				raw: raw, label: label, key: key, reader: reader, stream: prepared,
			})
			continue
		}
		if transformed {
			origin.Exact = nil
		}
		plan.imports = append(plan.imports, dependencyPlanImport{
			raw: raw, label: label, role: dependency.role, stream: carrier.Stream(prepared, origin),
		})
	}
	// Portable refs retain their own explicit provenance. Unlocated local
	// dependencies are materialized into the new destination, so a Bundle does
	// not need external ordered refs and its plan remains fixed before NewWriter
	// emits metadata.
	plan.refs = nil
	return plan, nil
}

// portableSnapshotDependencyRef keeps dependencies whose carrier already has
// portable provenance. A logical Manifest selected from a located Bundle is
// made explicit as that Bundle's located @manifest selector; a Manifest that
// came from the remote fetcher and an already-located file ref remain unchanged.
// Unlocated Bundle/file sources deliberately fall through to materialization.
func portableSnapshotDependencyRef(ctx context.Context, dependency artifactDependency, reader *manifestbundle.Reader, opts RunOptions) (string, bool, error) {
	ref, err := manifest.ParseRef(dependency.raw)
	if err != nil {
		return "", false, err
	}
	if ref.Scheme == manifest.RefSchemeFile {
		if ref.Location == "" {
			return "", false, nil
		}
		return ref.String(), true, nil
	}
	if ref.Scheme != manifest.RefSchemeManifest {
		return "", false, nil
	}
	if reader == nil {
		return ref.String(), true, nil
	}

	lookup := snapshotDependencyBundleLookup(dependency, opts)
	if lookup.binding == nil {
		return "", false, nil
	}
	physical, found, err := bundleManifestMergeRefWithLookup(ctx, dependency.raw, opts, lookup)
	if err != nil || !found {
		return "", false, err
	}
	physicalRef, err := manifest.ParseBaseRef(physical)
	if err != nil {
		return "", false, err
	}
	if !physicalRef.Portable() {
		return "", false, nil
	}
	return physicalRef.String(), true, nil
}

func openSnapshotDependency(ctx context.Context, dependency artifactDependency, opts RunOptions, knownPaths map[string]string, outputDir string, selections ...*string) (fetch.Stream, *manifestbundle.Reader, store.ContentKey, string, error) {
	var selected *string
	if len(selections) != 0 {
		selected = selections[0]
	}
	ref, err := manifest.ParseRef(dependency.raw)
	if err != nil {
		return nil, nil, store.ContentKey{}, "", fmt.Errorf("artifact dependency %q: %w", dependency.raw, err)
	}
	label := dependency.role.String() + " " + dependency.raw
	if ref.Scheme == manifest.RefSchemeLive {
		access, err := borrowRunStorage(opts)
		if err != nil {
			return nil, nil, store.ContentKey{}, label, err
		}
		defer access.Close()
		stream, scoped, err := access.OpenLive(ctx, ref)
		if err != nil {
			return nil, nil, store.ContentKey{}, label, err
		}
		if selected != nil {
			*selected, err = scoped.ScopeLiveRef(ref.String())
			if err != nil {
				return nil, nil, store.ContentKey{}, label, errors.Join(err, stream.Close())
			}
		}
		return stream, nil, store.ContentKey{}, label, nil
	}
	if ref.Scheme == manifest.RefSchemeManifest {
		key, err := manifest.ParseHexKey(ref.Path)
		if err != nil {
			return nil, nil, store.ContentKey{}, "", err
		}
		lookup := snapshotDependencyBundleLookup(dependency, opts)
		if lookup.err != nil {
			return nil, nil, store.ContentKey{}, "", fmt.Errorf("%s Bundle provenance: %w", label, lookup.err)
		}
		if lookup.fetcher != nil {
			var source manifestbundle.ManifestSource
			err := readretry.Do(ctx, func() error {
				var selectErr error
				source, selectErr = lookup.fetcher.SelectManifest(ctx, key)
				return selectErr
			})
			if err != nil {
				return nil, nil, store.ContentKey{}, "", err
			}
			if selected != nil {
				*selected, err = selectedDependencyRef(ref, source, lookup, opts)
				if err != nil {
					return nil, nil, store.ContentKey{}, "", err
				}
			}
			stream, err := readretry.Open(ctx, func() (fetch.Stream, error) { return source.OpenManifest(ctx, key) })
			return stream, source.Reader, key, label, err
		}
		if opts.Fetcher == nil {
			return nil, nil, store.ContentKey{}, "", fmt.Errorf("%s requires a Manifest fetcher", label)
		}
		if selected != nil {
			*selected = ref.String()
		}
		stream, err := readretry.Open(ctx, func() (fetch.Stream, error) { return opts.Fetcher.OpenManifest(ctx, key) })
		return stream, nil, key, label, err
	}
	if ref.Scheme != manifest.RefSchemeFile {
		return nil, nil, store.ContentKey{}, "", fmt.Errorf("%s uses unsupported scheme %q", label, ref.Scheme)
	}
	path, err := resolveBundleArtifactPath(ref, dependency.raw, knownPaths, outputDir, opts.RefLocations, bindingRelativeDirs(opts))
	if err != nil {
		return nil, nil, store.ContentKey{}, "", err
	}
	if selected != nil {
		bound := ref.Base()
		if bound.Location == "" {
			bound.Path, err = filepath.Abs(path)
			if err != nil {
				return nil, nil, store.ContentKey{}, "", err
			}
		}
		*selected = bound.String()
	}
	opened, err := artifact.OpenFileWithLocations(ctx, path, ref, opts.ManifestCfg, opts.CustomerKeyFn,
		opts.Fetcher, opts.RefLocations, opts.LocalCodec, opts.LocalRequired)
	if err != nil {
		return nil, nil, store.ContentKey{}, "", fmt.Errorf("open %s: %w", label, err)
	}
	key, bundled := opened.RootManifestKey()
	if !bundled {
		key = store.ContentKey{}
	}
	return opened, opened.BundleReader(), key, dependency.role.String() + " " + filepath.Base(path), nil
}

// Bind the selection already made by openSnapshotDependency. Do not select or
// reopen a carrier again merely to construct the operation's old reference set.
func selectedDependencyRef(logical manifest.Ref, source manifestbundle.ManifestSource, lookup bundleLookup, opts RunOptions) (string, error) {
	if source.Reader == nil {
		return logical.Base().String(), nil
	}
	raw, path := source.Ref, ""
	if source.Reader == lookup.reader {
		if lookup.binding == nil {
			// A borrowed current Bundle can be materialized without exposing
			// its carrier. Its Manifest lookup alias is not a Store identity.
			return "", nil
		}
		raw, path = lookup.binding.RootRef, lookup.binding.RootPath
	}
	ref, err := manifest.ParseBaseRef(raw)
	if err != nil || ref.Scheme != manifest.RefSchemeFile {
		// The final graph is still complete when the caller did not supply
		// a physical name for an already-open borrowed source. Only known
		// old identities contribute to the operation delta.
		return "", nil
	}
	ref = ref.Base()
	if ref.Location == "" && filepath.Base(ref.Path) == ref.Path && lookup.binding != nil {
		if parent, err := manifest.ParseBaseRef(lookup.binding.RootRef); err == nil {
			// A relative sibling selected from bundle/refs is in the current
			// carrier's named location, not the node's checkpoint namespace.
			ref.Location = parent.Location
		}
	}
	if ref.Location == "" {
		if path == "" {
			relativeDir := ""
			if lookup.binding != nil && lookup.binding.RootPath != "" {
				relativeDir = filepath.Dir(lookup.binding.RootPath)
			}
			if !filepath.IsAbs(ref.Path) && relativeDir == "" {
				return "", nil
			}
			path, err = opts.RefLocations.ResolveFile(ref, relativeDir)
			if err != nil {
				return "", err
			}
		}
		ref.Path, err = filepath.Abs(path)
		if err != nil {
			return "", err
		}
	}
	ref.DigestScheme, ref.Digest = "manifest", logical.Path
	return ref.String(), nil
}

func prepareSnapshotDependencyStream(ctx context.Context, stream fetch.Stream, role artifactDependencyRole, opts RunOptions) (fetch.Stream, bool, error) {
	if stream == nil {
		return nil, false, errors.New("nil dependency stream")
	}
	switch role {
	case dependencyMemorySnapshot:
		root, err := openMemoryCheckpointSnapshot(ctx, opts, stream, "")
		if err != nil {
			return nil, false, err
		}
		cfg, err := snapshot.ParseConfig(root.SnapshotConfig)
		if err != nil {
			return nil, false, errors.Join(err, root.Close())
		}
		canonical, err := snapshot.MarshalConfig(cfg)
		if err != nil || !bytes.Equal(canonical, root.SnapshotConfig) {
			if err == nil {
				err = errors.New("snapshot.cfg is not canonically encoded")
			}
			return nil, false, errors.Join(err, root.Close())
		}
		transformed := root.LocalCheckpoint != nil
		portable, err := artifact.PortableMemoryLayer(ctx, root)
		return portable, transformed, err
	case dependencyPureBlock:
		// Every byte, including a ZIP-shaped tail, belongs to the filesystem.
		return stream, false, nil
	case dependencyDiskLayer, dependencyRootImage:
		payload, sandboxLayer, err := sandboxfile.PayloadIfSandbox(ctx, stream, false)
		if err != nil {
			return nil, false, err
		}
		if role == dependencyDiskLayer {
			return payload, sandboxLayer, nil
		}
		originalSize := payload.Size()
		image, err := sandboxfile.OpenImageEnvelope(ctx, payload)
		if err != nil {
			return nil, false, err
		}
		// A root-image dependency remains a flattened image artifact. Its block
		// consumer narrows to Payload later; publication must retain config.json
		// so image defaults remain available to builders and cold starts.
		return image.FullStream, sandboxLayer || image.FullStream.Size() != originalSize, nil
	default:
		return nil, false, errors.Join(fmt.Errorf("unsupported dependency role %d", role), stream.Close())
	}
}

func snapshotLayerDependencies(opts RunOptions, memoryFromRefs []string, diskMerged []bool) ([]artifactDependency, error) {
	if opts.PortableConfig == nil {
		return nil, errors.New("snapshot Bundle requires immutable C0")
	}
	if len(diskMerged) != 1+len(opts.PortableConfig.Boot.Disks) {
		return nil, fmt.Errorf("snapshot Bundle disk merge count %d does not match C0", len(diskMerged))
	}
	dependencies := make([]artifactDependency, 0, len(memoryFromRefs)+8)
	for _, raw := range memoryFromRefs {
		dependencies = append(dependencies, artifactDependency{raw: raw, role: dependencyMemorySnapshot})
	}
	appendRef := func(raw string, role artifactDependencyRole) {
		if raw != "" && raw != "self" {
			dependencies = append(dependencies, artifactDependency{raw: raw, role: role})
		}
	}
	appendRoot := func(root *config.PortableRootConfig, merged bool, role artifactDependencyRole) {
		if root.Overlay == nil {
			if !merged {
				appendRef(root.Base, role)
			}
			for _, raw := range root.BaseFromRefs {
				appendRef(raw, role)
			}
			return
		}
		appendRef(root.Base, dependencyRootImage)
		if !merged {
			appendRef(root.Overlay.Base, dependencyDiskLayer)
		}
		for _, raw := range root.Overlay.BaseFromRefs {
			appendRef(raw, role)
		}
	}
	appendRoot(&opts.PortableConfig.Boot.Root, diskMerged[0], dependencyDiskLayer)
	if opts.SourceBinding != nil && !opts.PortableConfig.IsCheckpoint() && !diskMerged[0] {
		role := dependencyDiskLayer
		root := &opts.PortableConfig.Boot.Root
		if root.Base == "self" && root.Overlay != nil && root.Overlay.Base == "" {
			role = dependencyRootImage
		}
		appendRef(opts.SourceBinding.SandboxRef, role)
	}
	for i := range opts.PortableConfig.Boot.Disks {
		disk := &opts.PortableConfig.Boot.Disks[i]
		role := dependencyDiskLayer
		if disk.PureBlock {
			role = dependencyPureBlock
		}
		appendRoot(&disk.PortableRootConfig, diskMerged[i+1], role)
	}
	return dependencies, nil
}

type bundleLookup struct {
	binding *BundleSourceBinding
	reader  *manifestbundle.Reader
	fetcher *manifestbundle.ManifestFetcher
	err     error
}

func bundleLookupFor(binding *BundleSourceBinding, fallbackReader *manifestbundle.Reader, fallbackFetcher *manifestbundle.ManifestFetcher) bundleLookup {
	lookup := bundleLookup{binding: binding}
	if binding != nil {
		lookup.reader = binding.Reader
		lookup.fetcher = binding.Fetcher
		if (lookup.reader == nil) != (lookup.fetcher == nil) {
			lookup.err = errors.New("Bundle source reader/fetcher must be paired")
			return lookup
		}
	}
	if lookup.reader == nil && lookup.fetcher == nil {
		lookup.reader = fallbackReader
		lookup.fetcher = fallbackFetcher
	}
	if (lookup.reader == nil) != (lookup.fetcher == nil) {
		lookup.err = errors.New("Bundle lookup reader/fetcher must be paired")
	}
	return lookup
}

func sandboxBundleLookup(opts RunOptions) bundleLookup {
	if opts.SourceBinding != nil && opts.SourceBinding.BundleSource != nil {
		return bundleLookupFor(opts.SourceBinding.BundleSource, opts.BundleReader, opts.BundleFetcher)
	}
	if opts.MemoryBinding != nil && opts.MemoryBinding.BundleSource != nil {
		return bundleLookupFor(opts.MemoryBinding.BundleSource, opts.BundleReader, opts.BundleFetcher)
	}
	return bundleLookupFor(nil, opts.BundleReader, opts.BundleFetcher)
}

func memoryBundleLookup(opts RunOptions) bundleLookup {
	if opts.MemoryBinding == nil || opts.MemoryBinding.BundleSource == nil {
		return bundleLookup{}
	}
	return bundleLookupFor(opts.MemoryBinding.BundleSource, opts.BundleReader, opts.BundleFetcher)
}

func snapshotDependencyBundleLookup(dependency artifactDependency, opts RunOptions) bundleLookup {
	if dependency.role == dependencyMemorySnapshot {
		return memoryBundleLookup(opts)
	}
	return sandboxBundleLookup(opts)
}

func bundleSourceForManifest(ctx context.Context, key store.ContentKey, opts RunOptions) (string, string, bool, error) {
	return bundleSourceForLookup(ctx, key, opts, sandboxBundleLookup(opts))
}

func bundleSourceForLookup(ctx context.Context, key store.ContentKey, opts RunOptions, lookup bundleLookup) (string, string, bool, error) {
	if lookup.err != nil {
		return "", "", false, lookup.err
	}
	if lookup.fetcher == nil {
		return "", "", false, nil
	}
	var source manifestbundle.ManifestSource
	err := readretry.Do(ctx, func() error {
		var selectErr error
		source, selectErr = lookup.fetcher.SelectManifest(ctx, key)
		return selectErr
	})
	if err != nil {
		return "", "", false, err
	}
	if source.Reader == nil {
		stream, err := readretry.Open(ctx, func() (fetch.Stream, error) { return source.OpenManifest(ctx, key) })
		if err != nil {
			return "", "", false, err
		}
		if err := stream.Close(); err != nil {
			return "", "", false, err
		}
		return "", "", false, nil
	}
	bundleSource := lookup.binding
	if bundleSource == nil {
		return "", "", false, fmt.Errorf("selected Bundle source has no physical provenance")
	}
	if source.Reader == lookup.reader {
		return bundleSource.RootRef, bundleSource.RootPath, true, nil
	}
	if source.Ref == "" {
		return "", "", false, fmt.Errorf("selected referenced Bundle has no source ref")
	}
	ref, err := manifest.ParseBaseRef(source.Ref)
	if err != nil {
		return "", "", false, err
	}
	path, err := opts.RefLocations.ResolveFile(ref, filepath.Dir(bundleSource.RootPath))
	if err != nil {
		return "", "", false, err
	}
	return source.Ref, path, true, nil
}

func activeBundleSource(opts RunOptions) *BundleSourceBinding {
	return sandboxBundleLookup(opts).binding
}

func bundleManifestMergeRef(ctx context.Context, raw string, opts RunOptions) (string, bool, error) {
	return bundleManifestMergeRefWithLookup(ctx, raw, opts, sandboxBundleLookup(opts))
}

func bundleMemoryManifestMergeRef(ctx context.Context, raw string, opts RunOptions) (string, bool, error) {
	return bundleManifestMergeRefWithLookup(ctx, raw, opts, memoryBundleLookup(opts))
}

func bundleManifestMergeRefWithLookup(ctx context.Context, raw string, opts RunOptions, lookup bundleLookup) (string, bool, error) {
	ref, err := manifest.ParseRef(raw)
	if err != nil {
		return "", false, err
	}
	if ref.Scheme != manifest.RefSchemeManifest {
		return "", false, nil
	}
	key, err := manifest.ParseHexKey(ref.Path)
	if err != nil {
		return "", false, err
	}
	sourceRef, sourcePath, found, err := bundleSourceForLookup(ctx, key, opts, lookup)
	if err != nil || !found {
		return "", false, err
	}
	physical, err := manifest.ParseBaseRef(sourceRef)
	if err != nil {
		return "", false, err
	}
	if physical.Location == "" {
		physical.Path, err = filepath.Abs(sourcePath)
		if err != nil {
			return "", false, err
		}
	}
	physical.DigestScheme = "manifest"
	physical.Digest = manifest.HexKey(key)
	if err := physical.Validate(); err != nil {
		return "", false, err
	}
	return physical.String(), true, nil
}

func canonicalBundleSource(path string, ref manifest.Ref) (string, string, error) {
	if ref.Scheme != manifest.RefSchemeFile {
		return "", "", fmt.Errorf("Bundle source must use file://")
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return "", "", err
	}
	realPath, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", "", err
	}
	realPath, err = filepath.Abs(realPath)
	if err != nil {
		return "", "", err
	}
	ref.DigestScheme = ""
	ref.Digest = ""
	if ref.Location != "" {
		locationDir, err := filepath.EvalSymlinks(filepath.Dir(path))
		if err != nil {
			return "", "", err
		}
		if filepath.Clean(locationDir) != filepath.Clean(filepath.Dir(realPath)) {
			return "", "", fmt.Errorf("located Bundle alias target must remain in the same location directory")
		}
	}
	ref.Path = filepath.Base(realPath)
	raw := ref.String()
	if _, err := manifestbundle.EncodeRefs([]string{raw}); err != nil {
		return "", "", err
	}
	return raw, realPath, nil
}

func bundleKnownRefPaths(opts RunOptions) map[string]string {
	paths := make(map[string]string)
	add := func(identity, source, relativeDir string) {
		if identity == "" || source == "" {
			return
		}
		logical, err := manifest.ParseRef(identity)
		if err != nil {
			return
		}
		ref, err := manifest.ParseBaseRef(source)
		if err != nil || ref.Scheme != manifest.RefSchemeFile {
			return
		}
		path, err := opts.RefLocations.ResolveFile(ref, relativeDir)
		if err == nil {
			paths[logical.Base().String()] = path
		}
	}
	if opts.SourceBinding != nil {
		add(opts.SourceBinding.SandboxRef, opts.SourceBinding.RuntimeRef, opts.SourceBinding.RelativeDir)
	}
	if opts.MemoryBinding != nil {
		add(opts.MemoryBinding.SnapshotRef, opts.MemoryBinding.RuntimeRef, opts.MemoryBinding.RelativeDir)
		for _, raw := range opts.MemoryBinding.FromRefs {
			if ref, err := manifest.ParseRef(raw); err == nil && ref.Scheme == manifest.RefSchemeFile {
				if path, resolveErr := opts.RefLocations.ResolveFile(ref, opts.MemoryBinding.RelativeDir); resolveErr == nil {
					paths[ref.Base().String()] = path
				}
			}
		}
	}
	if opts.PortableConfig != nil && opts.Cfg != nil {
		mapRootBinding(paths, &opts.PortableConfig.Boot.Root, &opts.Cfg.Boot.Root, opts.SourceBinding, opts.RefLocations)
		for i := range opts.PortableConfig.Boot.Disks {
			if i < len(opts.Cfg.Boot.Disks) {
				mapRootBinding(paths, &opts.PortableConfig.Boot.Disks[i].PortableRootConfig, &opts.Cfg.Boot.Disks[i].RootConfig, opts.SourceBinding, opts.RefLocations)
			}
		}
	}
	return paths
}

func mapRootBinding(paths map[string]string, portable *config.PortableRootConfig, runtime *config.RootConfig, source *RunSourceBinding, locations config.RefLocations) {
	if portable == nil || runtime == nil {
		return
	}
	mapOne := func(logical, bound string) {
		if logical == "" || logical == "self" || bound == "" {
			return
		}
		if ref, err := manifest.ParseBaseRef(bound); err == nil && ref.Scheme == manifest.RefSchemeFile {
			relativeDir := ""
			if source != nil {
				relativeDir = source.RelativeDir
			}
			if path, resolveErr := locations.ResolveFile(ref, relativeDir); resolveErr == nil {
				paths[logical] = path
			}
		}
	}
	mapOne(portable.Base, runtime.Base)
	for i, logical := range portable.BaseFromRefs {
		if i < len(runtime.BaseFromRefs) {
			mapOne(logical, runtime.BaseFromRefs[i])
		}
	}
	if portable.Overlay != nil && runtime.Overlay != nil {
		mapOne(portable.Overlay.Base, runtime.Overlay.Base)
		for i, logical := range portable.Overlay.BaseFromRefs {
			if i < len(runtime.Overlay.BaseFromRefs) {
				mapOne(logical, runtime.Overlay.BaseFromRefs[i])
			}
		}
	}
}

func bindingRelativeDirs(opts RunOptions) []string {
	var dirs []string
	if opts.SourceBinding != nil && opts.SourceBinding.RelativeDir != "" {
		dirs = append(dirs, opts.SourceBinding.RelativeDir)
	}
	if opts.MemoryBinding != nil && opts.MemoryBinding.RelativeDir != "" {
		dirs = append(dirs, opts.MemoryBinding.RelativeDir)
	}
	return dirs
}

func resolveBundleArtifactPath(ref manifest.Ref, raw string, known map[string]string, outputDir string, locations config.RefLocations, relativeDirs []string) (string, error) {
	if path := known[ref.Base().String()]; path != "" {
		return path, nil
	}
	if ref.Location != "" {
		path, err := locations.ResolveFile(ref, "")
		if err != nil {
			return "", err
		}
		return path, nil
	}
	if filepath.IsAbs(ref.Path) {
		return ref.Path, nil
	}
	var candidates []string
	for _, relativeDir := range relativeDirs {
		candidates = append(candidates, filepath.Join(relativeDir, filepath.Base(ref.Path)))
	}
	if outputDir != "" {
		candidates = append(candidates, filepath.Join(outputDir, filepath.Base(ref.Path)))
	}
	candidates = append(candidates, ref.Path)
	for _, candidate := range candidates {
		info, err := os.Stat(candidate)
		if err == nil && info.Mode().IsRegular() {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("snapshot Bundle cannot resolve unlocated local ref %q before pause", raw)
}

// memoryRefsForSnapshot retains an unmerged chain (including external lowers).
// Owned prefix composition is performed by prepareMemoryHistory before this.
func memoryRefsForSnapshot(binding *MemorySourceBinding) ([]string, error) {
	if binding == nil {
		return nil, nil
	}
	refs := prependRef(binding.SnapshotRef, binding.FromRefs)
	normalized, err := normalizeLocalMemoryRefs(refs)
	if err != nil {
		return nil, err
	}
	if err := validateProspectiveMemoryConfig(normalized); err != nil {
		return nil, fmt.Errorf("snapshot: prospective memory config: %w", err)
	}
	return normalized, nil
}

func validateProspectiveMemoryConfig(refs []string) error {
	// The final E identity is not known until capture, but every sink emits a
	// bounded content-addressed ref. Validate the complete prospective S config
	// with the longest local E ref shape so count, duplicates, ref syntax and
	// the serialized-size limit all fail before quiesce. Callers repeat this
	// after dependency rewriting because distinct source aliases may collapse
	// to one content-addressed output identity.
	probeDigest := strings.Repeat("f", 64)
	if _, err := snapshot.MarshalConfig(&snapshot.Config{
		Version:    snapshot.SnapshotConfigVersion,
		SandboxRef: "file://" + probeDigest + ".sandbox@digest:" + probeDigest,
		FromRefs:   refs,
	}); err != nil {
		return err
	}
	return nil
}

func currentDiskParentBinding(opts RunOptions, index int) (string, string, error) {
	if opts.SourceBinding == nil {
		return "", "", nil
	}
	raw := ""
	relativeDir := opts.SourceBinding.RelativeDir
	if index == 0 {
		root := &opts.PortableConfig.Boot.Root
		if root.Base == "self" && root.Overlay != nil && root.Overlay.Base == "" {
			// self is the immutable EROFS image. The active ext4 upper is a
			// different device and must never be merged with the Sandbox payload.
			return "", "", nil
		}
		raw = opts.SourceBinding.RuntimeRef
	} else {
		diskIndex := index - 1
		if diskIndex >= len(opts.Cfg.Boot.Disks) {
			return "", "", fmt.Errorf("data disk index %d is out of range", diskIndex)
		}
		disk := &opts.Cfg.Boot.Disks[diskIndex].RootConfig
		raw = disk.Base
		if disk.Overlay != nil {
			raw = disk.Overlay.Base
		}
	}
	if raw == "" {
		return "", "", nil
	}
	ref, err := manifest.ParseRef(raw)
	if err != nil {
		return "", "", err
	}
	if ref.Scheme != manifest.RefSchemeFile || ref.DigestScheme == "manifest" {
		return ref.String(), "", nil
	}
	resolved, err := resolvedBindingMergeRef(ref.String(), relativeDir, opts.RefLocations)
	if err != nil {
		return "", "", err
	}
	resolvedRef, err := manifest.ParseRef(resolved)
	if err != nil {
		return "", "", err
	}
	return resolvedRef.String(), resolvedRef.Path, nil
}

// newDiskMergeBaseOpener narrows a Sandbox E parent to its disk Payload before
// local merge. Ordinary overlay tarstreams remain whole.
func newDiskMergeBaseOpener(opts RunOptions) snapshot.MergeBaseOpener {
	return func(ctx context.Context, raw string) (fetch.Stream, error) {
		ref, err := manifest.ParseRef(raw)
		if err != nil || ref.Scheme != manifest.RefSchemeFile {
			return nil, fmt.Errorf("merge base requires resolved file:// ref")
		}
		path, err := opts.RefLocations.ResolveFile(ref, "")
		if err != nil {
			return nil, err
		}
		opened, err := artifact.OpenFileWithLocations(ctx, path, ref, opts.ManifestCfg, opts.CustomerKeyFn,
			opts.Fetcher, opts.RefLocations, opts.LocalCodec, opts.LocalRequired)
		if err != nil {
			return nil, err
		}
		requireSandbox := filepath.Ext(ref.Path) == ".sandbox"
		payload, _, err := sandboxfile.PayloadIfSandbox(ctx, opened, requireSandbox)
		if err != nil {
			return nil, err
		}
		return payload, nil
	}
}

// newMemoryMergeBaseOpener exposes only S's memory prefix. In particular, the
// strict Snapshot ZIP can never be merged into guest RAM during re-snapshot.
func newMemoryMergeBaseOpener(opts RunOptions) snapshot.MergeBaseOpener {
	return func(ctx context.Context, raw string) (fetch.Stream, error) {
		ref, err := manifest.ParseRef(raw)
		if err != nil || ref.Scheme != manifest.RefSchemeFile {
			return nil, fmt.Errorf("memory merge base requires resolved file:// ref")
		}
		path, err := opts.RefLocations.ResolveFile(ref, "")
		if err != nil {
			return nil, err
		}
		opened, err := artifact.OpenFileWithLocations(ctx, path, ref, opts.ManifestCfg, opts.CustomerKeyFn,
			opts.Fetcher, opts.RefLocations, opts.LocalCodec, opts.LocalRequired)
		if err != nil {
			return nil, err
		}
		root, err := openMemoryCheckpointSnapshot(ctx, opts, opened, filepath.Dir(path))
		if err != nil {
			return nil, err
		}
		return root.Memory, nil
	}
}

func resolvedBindingMergeRef(raw, relativeDir string, locations config.RefLocations) (string, error) {
	ref, err := manifest.ParseRef(raw)
	if err != nil || ref.Scheme != manifest.RefSchemeFile || ref.Digest == "" || ref.DigestScheme == "manifest" {
		return "", fmt.Errorf("scheme-qualified local file identity required")
	}
	path, err := locations.ResolveFile(ref, relativeDir)
	if err != nil {
		return "", err
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return "", err
	}
	ref.Path = path
	ref.Location = ""
	if err := ref.Validate(); err != nil {
		return "", err
	}
	return ref.String(), nil
}

func normalizeLocalMemoryRefs(refs []string) ([]string, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	out := make([]string, len(refs))
	for i, raw := range refs {
		ref, err := manifest.ParseRef(raw)
		if err != nil {
			return nil, fmt.Errorf("snapshot: memory ref[%d] is invalid", i)
		}
		if !ref.Portable() {
			base := filepath.Base(ref.Path)
			if ref.Path == "" || base == "." || base == ".." || base == string(filepath.Separator) {
				return nil, fmt.Errorf("snapshot: memory ref[%d] has no artifact basename", i)
			}
			ref.Path = base
		}
		out[i] = ref.Base().String()
	}
	return out, nil
}

// prependRef returns [ref] ++ rest when ref is non-empty, else nil. Used to
// extend a layered chain by the parent's top layer.
func prependRef(ref string, rest []string) []string {
	if ref == "" {
		return nil
	}
	out := make([]string, 0, 1+len(rest))
	out = append(out, ref)
	out = append(out, rest...)
	return out
}

// canonicalizeConfiguredTarRefs replaces every local immutable disk ref in the
// live config with the actual policy-normalized identity returned by its
// artifact. Paths and named locations are preserved for later opens. The
// physical carrier determines whether the resulting identity is @digest,
// @hmac, or a Bundle @manifest selector.
func canonicalizeConfiguredTarRefs(cfg *config.SandboxConfig, locations config.RefLocations, codec tarstream.Codec, required bool) error {
	return canonicalizeConfiguredTarRefsWithOpener(context.Background(), cfg, locations, codec, required, nil)
}

func canonicalizeConfiguredTarRefsWithOpener(ctx context.Context, cfg *config.SandboxConfig, locations config.RefLocations, codec tarstream.Codec, required bool, opener FileStreamOpener) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if cfg == nil {
		return fmt.Errorf("sandbox config is nil")
	}
	normalize := func(field string, target *string) error {
		if target == nil || *target == "" {
			return nil
		}
		ref, err := canonicalConfiguredTarRefWithOpener(ctx, *target, locations, codec, required, opener)
		if err != nil {
			return fmt.Errorf("%s: %w", field, err)
		}
		*target = ref
		return nil
	}
	normalizeList := func(field string, refs []string) error {
		for i := range refs {
			if err := normalize(fmt.Sprintf("%s[%d]", field, i), &refs[i]); err != nil {
				return err
			}
		}
		return nil
	}
	normalizeRoot := func(field string, root *config.RootConfig) error {
		if err := normalize(field+".base", &root.Base); err != nil {
			return err
		}
		if err := normalizeList(field+".base_from_refs", root.BaseFromRefs); err != nil {
			return err
		}
		if root.Overlay == nil {
			return nil
		}
		if err := normalize(field+".overlay.base", &root.Overlay.Base); err != nil {
			return err
		}
		return normalizeList(field+".overlay.base_from_refs", root.Overlay.BaseFromRefs)
	}
	if err := normalizeRoot("boot.root", &cfg.Boot.Root); err != nil {
		return err
	}
	for i := range cfg.Boot.Disks {
		disk := &cfg.Boot.Disks[i]
		field := fmt.Sprintf("boot.disks[%d]", i)
		if disk.Disk != nil {
			// Inline DiskV1 supplies the immutable graph. Capture and CurrentRun
			// consume the same host-resolved graph as the cold data path.
			src := *disk.Disk
			src.BaseFromRefs = append([]string(nil), src.BaseFromRefs...)
			qualify := func(raw *string) error {
				if *raw == "" {
					return nil
				}
				ref, err := manifest.ParseBaseRef(*raw)
				if err != nil {
					return err
				}
				if ref.Scheme != manifest.RefSchemeFile || ref.DigestScheme != "" {
					return nil
				}
				// A pure layer may end in valid ZIP bytes or use a .sandbox
				// filename. Its identity comes from the outer transport.
				path, err := locations.ResolveFile(ref, "")
				if err != nil {
					return err
				}
				var stream fetch.Stream
				if opener != nil {
					stream, err = opener(ctx, path, ref)
				} else {
					stream, _, err = openLocalDiskStream(path, ref, codec, required)
				}
				if err != nil {
					return err
				}
				pinned, err := pureFileIdentity(ref, stream)
				if err = errors.Join(err, stream.Close()); err != nil {
					return err
				}
				*raw = pinned.String()
				return nil
			}
			if err := qualify(&src.Base); err != nil {
				return err
			}
			for j := range src.BaseFromRefs {
				if err := qualify(&src.BaseFromRefs[j]); err != nil {
					return err
				}
			}
			disk.Disk = &src
			disk.Base, disk.BaseFromRefs, disk.PureBlock = src.Base, src.BaseFromRefs, true
			continue
		}
		if disk.PureBlock {
			continue
		} // graph from a content-identified artifact
		if err := normalizeRoot(field, &disk.RootConfig); err != nil {
			return err
		}
	}
	return nil
}

func canonicalConfiguredTarRef(raw string, locations config.RefLocations, codec tarstream.Codec, required bool) (string, error) {
	return canonicalConfiguredTarRefWithOpener(context.Background(), raw, locations, codec, required, nil)
}

func canonicalConfiguredTarRefWithOpener(ctx context.Context, raw string, locations config.RefLocations, codec tarstream.Codec, required bool, opener FileStreamOpener) (string, error) {
	ref, err := manifest.ParseBaseRef(raw)
	if err != nil {
		return "", protectLocalArtifactError(codec, "parse local artifact ref", err)
	}
	if ref.Scheme == manifest.RefSchemeManifest || ref.Scheme == manifest.RefSchemeLive {
		return ref.String(), nil
	}
	stream, _, err := OpenDiskStreamAtWithOpener(ctx, raw, nil, locations, "", codec, required, opener)
	if err != nil {
		return "", err
	}
	if selected, ok := stream.(interface {
		RootManifestKey() (store.ContentKey, bool)
	}); ok {
		if key, isBundle := selected.RootManifestKey(); isBundle {
			if err := stream.Close(); err != nil {
				return "", err
			}
			ref.DigestScheme, ref.Digest = "manifest", manifest.HexKey(key)
			if err := ref.Validate(); err != nil {
				return "", fmt.Errorf("invalid canonical local Bundle ref: %w", err)
			}
			return ref.String(), nil
		}
	}
	digester, ok := stream.(tarstream.Digester)
	if !ok {
		_ = stream.Close()
		return "", fmt.Errorf("local artifact has no declared digest")
	}
	scheme, digest := digester.Digest()
	if err := stream.Close(); err != nil {
		return "", err
	}
	ref.DigestScheme, ref.Digest = scheme, digest
	if err := ref.Validate(); err != nil {
		return "", fmt.Errorf("invalid canonical local artifact ref")
	}
	return ref.String(), nil
}

// buildRuntimeRef produces the canonical snapshot ref for the PMEM runtime
// bundle. boot.runtime is file-only by configuration contract.
func buildRuntimeRef(uri string) (string, error) {
	if !strings.HasPrefix(uri, "file://") {
		return "", fmt.Errorf("expected file://, got %q", uri)
	}
	path := strings.TrimPrefix(uri, "file://")
	info, err := runtimebundle.Inspect(path)
	if err != nil {
		return "", err
	}
	return "file://" + filepath.Base(path) + "@" + info.Digest, nil
}

// buildDiskRef passes manifest identities through and reads a local tarstream
// artifact's declared identity without scanning its payload.
func buildDiskRef(uri string, locations config.RefLocations, codec tarstream.Codec, required bool) (string, error) {
	return buildDiskRefWithOpener(uri, locations, codec, required, nil)
}

func buildDiskRefWithOpener(uri string, locations config.RefLocations, codec tarstream.Codec, required bool, opener FileStreamOpener) (string, error) {
	ref, err := manifest.ParseBaseRef(uri)
	if err != nil {
		return "", err
	}
	if ref.Scheme == manifest.RefSchemeManifest || ref.Scheme == manifest.RefSchemeLive {
		return ref.String(), nil
	}
	stream, _, err := OpenDiskStreamAtWithOpener(context.Background(), uri, nil, locations, "", codec, required, opener)
	if err != nil {
		return "", err
	}
	defer stream.Close()
	if selected, ok := stream.(interface {
		RootManifestKey() (store.ContentKey, bool)
	}); ok {
		if key, isBundle := selected.RootManifestKey(); isBundle {
			ref.Path = filepath.Base(ref.Path)
			ref.DigestScheme, ref.Digest = "manifest", manifest.HexKey(key)
			if err := ref.Validate(); err != nil {
				return "", fmt.Errorf("file artifact ref: %w", err)
			}
			return ref.String(), nil
		}
	}
	digester, ok := stream.(tarstream.Digester)
	if !ok {
		return "", fmt.Errorf("file artifact has no declared digest")
	}
	scheme, digest := digester.Digest()
	ref.Path = filepath.Base(ref.Path)
	ref.DigestScheme = scheme
	ref.Digest = digest
	if err := ref.Validate(); err != nil {
		return "", fmt.Errorf("file artifact ref: %w", err)
	}
	return ref.String(), nil
}

// resolvedLocalMergeRef binds an already-resolved local path to the canonical
// identity carried in snapshot provenance. Merge preflight and Take both open
// this exact ref, avoiding basename inference and TOCTOU loss of the expected
// digest between the two stages.
func resolvedLocalMergeRef(path, raw string) (string, error) {
	ref, err := manifest.ParseRef(raw)
	if err != nil || ref.Scheme != manifest.RefSchemeFile || ref.Portable() || ref.Digest == "" {
		return "", fmt.Errorf("scheme-qualified local file identity required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve local merge path: %w", err)
	}
	ref.Path = abs
	ref.Location = ""
	if err := ref.Validate(); err != nil {
		return "", fmt.Errorf("invalid local merge identity")
	}
	return ref.String(), nil
}

func generateSandboxID() string {
	b := make([]byte, 4)
	if f, err := os.Open("/dev/urandom"); err == nil {
		defer f.Close()
		_, _ = f.Read(b)
		return fmt.Sprintf("sb-%x", b)
	}
	return "sb-default"
}

func validateSandboxID(sandboxID string) error {
	if err := ValidatePathID(sandboxID); err != nil {
		return fmt.Errorf("sandbox id %q must be one non-empty path component", sandboxID)
	}
	return nil
}
