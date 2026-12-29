// Package restore implements the `sandbox-ctl run --restore=` lifecycle. It
// opens Snapshot S, follows snapshot.cfg.sandbox_ref to Sandbox E for portable
// workload and disk provenance, and starts the matching executor over the
// validated, layered memory and disk sources.
package restore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestbundle "github.com/kuasar-sandbox/accelerator/pkg/manifest/bundle"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/ingest"
	"github.com/kuasar-sandbox/accelerator/pkg/readerr"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/internal/checkpointmode"
	"github.com/kuasar-sandbox/sandboxer/internal/chmemory"
	"github.com/kuasar-sandbox/sandboxer/internal/diskpolicy"
	"github.com/kuasar-sandbox/sandboxer/internal/executor"
	"github.com/kuasar-sandbox/sandboxer/internal/readretry"
	"github.com/kuasar-sandbox/sandboxer/internal/runidentity"
	"github.com/kuasar-sandbox/sandboxer/internal/sourcebind"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/chapi"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/guestlink"
	"github.com/kuasar-sandbox/sandboxer/pkg/internal/gvisorstate"
	"github.com/kuasar-sandbox/sandboxer/pkg/internal/sentrynet"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
	"github.com/kuasar-sandbox/sandboxer/pkg/resctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandbox"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/stdio"
	"github.com/kuasar-sandbox/sandboxer/pkg/tapfd"
	"github.com/kuasar-sandbox/sandboxer/pkg/uffd"
	"github.com/kuasar-sandbox/sandboxer/pkg/util"
)

// Options is the restore-specific input.
//
// Snapshot can be supplied either as a local file path or as a
// manifest:// URI. When a manifest:// URI is given, Fetcher must
// be non-nil and the bundle is read via fetch.Fetcher (chunk-granular,
// cache-ctl backed); the uffd source becomes ManifestSnapshotSource
// instead of SparseSnapshotSource.
//
// Disk refs in the referenced Sandbox E likewise support manifest:// when
// Fetcher is set. Parent .sandbox refs are always narrowed to their Payload.
type Options struct {
	// Executor constrains restore. An empty value preserves KVM isolation.
	Executor         string
	sentry           *gvisorstate.Info
	LiveFrom         []live.Input
	LiveFiles        map[int]*os.File
	LiveRefs         []string // Complete inventory from the same Live publication.
	HolderExecutable string   // used for Live reception and later Holder launches on the restored runtime
	RunID            string   // identity of this new execution, independent of retained disks
	storage          *artifact.ProcessStorage
	Storage          *artifact.ProcessStorage // borrowed shared artifact and Live receiving access
	EnableCheckpoint bool                     // persistent multi-version writable disks
	// Deprecated: only selects automatic Live reception (including BindDisk). New checkpoints use local.
	CheckpointMode      string
	CurrentRun          *artifact.CurrentRun
	checkpointPlan      *sandbox.CheckpointDiskPlan
	checkpointFollower  *sandbox.CheckpointFollower
	checkpointReopen    []string
	checkpointOwner     *diffstore.DirectoryOwner
	SnapshotPath        string                 // file path; mutually exclusive with SnapshotManifestKey
	SnapshotManifestKey string                 // hex content key; mutually exclusive with SnapshotPath
	SnapshotRef         string                 // canonical portable root ref; empty for a node-local file
	HostCfg             *config.SandboxConfig  // host yaml: TAP, blk1.diff, etc.
	HostPresence        config.FieldPresence   // explicit host YAML fields for restore ownership checks
	ManifestCfg         *config.ManifestConfig // storage settings for capture from a restored sandbox
	Fetcher             fetch.Fetcher          // required when any URI is manifest://; caller owns lifecycle
	CustomerKeyFn       ingest.CustomerKeyFunc // process-fixed key used by later snapshot upload
	LocalCodec          tarstream.Codec        // nil when crypto.local=off
	LocalRequired       bool                   // reject plaintext local artifacts and active diffs
	RefLocations        config.RefLocations    // trusted named file locations
	ArtifactRelativeDir string                 // trusted directory of the referenced Sandbox E
	SandboxID           string
	PathID              string // run/base-root directory leaf; defaults to SandboxID
	CHBinary            string
	RuntimeRoot         string        // tmpfs run root; "/run/sandbox" by default
	BaseRoot            string        // on-disk base root (fresh overlay diff); "/var/lib/sandbox" by default
	StatsJSONPath       string        // if non-empty, dump uffd + per-backend stats here on exit
	StatsInterval       time.Duration // if > 0, periodically log lazy-load stats; 0 = off
	StdioMode           stdio.Mode    // CH process stdio wiring; see pkg/stdio

	// PingFatalThreshold: same semantics as sandbox.RunOptions —
	// SIGTERM CH after N consecutive ping failures. 0 disables.
	PingFatalThreshold int

	// Forwards are parsed `--connect` port-forward directives — a restored
	// sandbox re-opens the same host-local listeners (forward.go). Empty →
	// no port forwarding.
	Forwards []sandbox.ForwardSpec

	// NotifyReadiness receives the one-shot startup milestones for this run.
	// nil preserves the historical behavior exactly.
	NotifyReadiness sandbox.ReadinessNotify
	// OnSentryNetworkReady runs once for an external Sentry NIC after netstack
	// is configured, before guest launch/restore. The port owner can enable the
	// current attachment here. Return an error to abort and clean up the target.
	// The caller still owns port reconciliation, release and publication.
	OnSentryNetworkReady func(context.Context) error
	// ReconfigureSentryNetwork allows a new IPv4 address, prefix, gateway or
	// MTU for this restoration only. The TAP topology and MAC must match.
	// The Sentry rejects incompatible saved bindings before restoring sockets.
	ReconfigureSentryNetwork bool

	checkpointReleaseSources func() error // temporary source pins; writers own the handoff
}

func (opts Options) borrowStorage() (*artifact.ProcessStorage, error) {
	if opts.storage != nil {
		return opts.storage.BorrowWithFetcher(opts.Fetcher), nil
	}
	if opts.Storage != nil {
		if opts.Fetcher == nil {
			return opts.Storage.Borrow(), nil
		}
		return opts.Storage.BorrowWithFetcher(opts.Fetcher), nil
	}
	return artifact.NewProcessStorageWithLocalAccess(opts.ManifestCfg, opts.CustomerKeyFn, opts.LocalCodec, opts.LocalRequired, opts.Fetcher)
}

// Scope the disk opener at the same instant as the manifest fetcher. A
// sibling E Bundle can add another layer of resolution over the S Bundle.
func (opts Options) withBundleFetcher(f fetch.Fetcher) Options {
	opts.Fetcher = f
	opts.storage = opts.storage.BorrowWithFetcher(f)
	return opts
}

func (opts Options) openFile(ctx context.Context, path string, ref manifest.Ref) (*artifact.OpenedFile, error) {
	if opts.storage != nil {
		return opts.storage.BorrowWithFetcher(opts.Fetcher).OpenFileWithLocations(ctx, path, ref, opts.RefLocations)
	}
	return artifact.OpenFileWithLocations(ctx, path, ref, opts.ManifestCfg, opts.CustomerKeyFn, opts.Fetcher, opts.RefLocations, opts.LocalCodec, opts.LocalRequired)
}

func (opts Options) openSnapshot(ctx context.Context, stream fetch.Stream, directory string) (*snapshotfile.Root, error) {
	storage, err := opts.borrowStorage()
	if err != nil {
		return nil, errors.Join(err, stream.Close())
	}
	return artifact.OpenOwnedSnapshot(ctx, storage, stream, artifact.SnapshotOpenOptions{
		LocalDirectory: directory, RefLocations: opts.RefLocations,
	})
}

// Run executes restore. Returns the CH exit code.
func Run(ctx context.Context, opts Options) (code int, retErr error) {
	mode, err := checkpointmode.ForInstance(opts.EnableCheckpoint, opts.CheckpointMode)
	if err != nil {
		return -1, err
	}
	opts.CheckpointMode = mode
	if !sandbox.HasRuntimeOwner(ctx) {
		r, err := sandbox.RunLifecycle(ctx, func(life context.Context) (int, error) { return run(life, opts) })
		if err != nil {
			return -1, err
		}
		return sandbox.WaitRun(ctx, r)
	}
	return run(ctx, opts)
}

func run(ctx context.Context, opts Options) (code int, retErr error) {
	if opts.Storage != nil {
		opts.ManifestCfg = opts.Storage.ManifestConfig()
		opts.CustomerKeyFn = opts.Storage.CustomerKeyFunc()
		opts.LocalCodec = opts.Storage.LocalCodec()
		opts.LocalRequired = opts.Storage.LocalRequired()
		if opts.Fetcher == nil {
			opts.Fetcher = opts.Storage.Fetcher()
		}
	}
	if len(opts.LiveFrom) > 0 && !opts.EnableCheckpoint {
		return -1, errors.New("Live sources require enable-checkpoint")
	}
	if opts.SnapshotPath == "" && opts.SnapshotManifestKey == "" && !strings.HasPrefix(opts.SnapshotRef, "live://") {
		return -1, errors.New("restore: SnapshotPath or SnapshotManifestKey required")
	}
	if opts.SnapshotPath != "" && opts.SnapshotManifestKey != "" {
		return -1, errors.New("restore: SnapshotPath and SnapshotManifestKey are mutually exclusive")
	}
	if opts.SnapshotManifestKey != "" && opts.Fetcher == nil {
		return -1, errors.New("restore: manifest:// snapshot requires Fetcher")
	}
	if opts.HostCfg == nil {
		return -1, errors.New("restore: HostCfg required")
	}
	if opts.LocalRequired && opts.LocalCodec == nil {
		return -1, errors.New("restore: LocalRequired requires LocalCodec")
	}
	if opts.LocalCodec != nil && opts.CustomerKeyFn == nil {
		return -1, errors.New("restore: LocalCodec requires CustomerKeyFn")
	}
	if err := config.ValidateRestoreRequest(opts.HostCfg, opts.HostPresence, opts.Executor, opts.SnapshotPath != ""); err != nil {
		return -1, err
	}
	storage, err := opts.borrowStorage()
	if err != nil {
		return -1, err
	}
	defer storage.Close()
	opts.storage, opts.CustomerKeyFn = storage, storage.CustomerKeyFunc()
	var diffCustomerKey [32]byte
	if opts.LocalCodec != nil {
		var err error
		diffCustomerKey, err = opts.CustomerKeyFn()
		if err != nil {
			return -1, fmt.Errorf("restore: diff customer key: %w", err)
		}
		defer clear(diffCustomerKey[:])
	}
	prefetchMode, err := config.ParsePrefetchMode(opts.HostCfg.Restore.Prefetch)
	if err != nil {
		return -1, err
	}
	if opts.SandboxID == "" {
		opts.SandboxID = "rs-default"
	}
	if err := validateRestoreSandboxID(opts.SandboxID); err != nil {
		return -1, err
	}
	pathID, err := sandbox.ResolvePathID(opts.SandboxID, opts.PathID)
	if err != nil {
		return -1, fmt.Errorf("restore: %w", err)
	}
	opts.PathID = pathID
	if opts.RuntimeRoot == "" {
		opts.RuntimeRoot = "/run/sandbox"
	}
	if opts.BaseRoot == "" {
		opts.BaseRoot = sandbox.DefaultBaseRoot
	}

	if len(opts.LiveFrom) > 0 {
		if opts.storage.LiveOwner() != nil {
			return -1, errors.New("Live sources already have a receiving owner")
		}
		owner, err := opts.storage.NewLiveOwner(context.Background(), artifact.LiveOptions{Directory: filepath.Join(sandbox.DefaultBaseDir(opts.BaseRoot, opts.PathID), "checkpoint"), Owner: opts.SandboxID, Mode: opts.CheckpointMode, EnableCheckpoint: opts.EnableCheckpoint, Inputs: opts.LiveFrom, Files: opts.LiveFiles, Refs: opts.LiveRefs, RequiredRefs: artifact.KnownLiveRefs(opts.HostCfg, opts.SnapshotRef), Executable: opts.HolderExecutable})
		if err != nil {
			return -1, err
		}
		if !sandbox.RetainLiveOwner(ctx, owner, true) {
			defer owner.Close()
		}
		opts.storage = opts.storage.WithLiveOwner(owner)
	}
	if len(opts.LiveFrom) == 0 && opts.EnableCheckpoint {
		scoped, closer, err := opts.storage.OpenCheckpointLiveAccess(ctx, filepath.Join(sandbox.DefaultBaseDir(opts.BaseRoot, opts.PathID), "checkpoint"))
		if err != nil {
			return -1, err
		}
		if closer != nil {
			defer closer.Close()
		}
		opts.storage = scoped
	}
	if owner := opts.storage.LiveOwner(); owner != nil {
		sandbox.RetainLiveOwner(ctx, owner, len(opts.LiveFrom) > 0)
	}
	root, err := openRootSnapshot(ctx, opts)
	if err != nil {
		return -1, fmt.Errorf("open snapshot: %w", err)
	}
	opts = root.opts
	snapshotRoot, err := opts.openSnapshot(ctx, root.stream, "")
	if err != nil {
		return -1, fmt.Errorf("open Snapshot S: %w", err)
	}
	defer snapshotRoot.Close()
	memoryConfig, err := snapshot.ParseConfig(snapshotRoot.SnapshotConfig)
	if err != nil {
		return -1, fmt.Errorf("unsupported snapshot format/version: %w", err)
	}
	canonicalSnapshotConfig, err := snapshot.MarshalConfig(memoryConfig)
	if err != nil {
		return -1, err
	}
	if string(canonicalSnapshotConfig) != string(snapshotRoot.SnapshotConfig) {
		return -1, errors.New("snapshot.cfg is not canonically encoded")
	}
	var sentryBuild string
	requested := opts.Executor
	opts.Executor, err = executor.Restore(requested, memoryConfig.EffectiveExecutor())
	if err != nil {
		return -1, err
	}
	if requested == executor.Auto && opts.SnapshotPath != "" {
		if err := config.ForExecutor(opts.Executor).ValidateRestoreHostConfigWithPresence(opts.HostCfg, opts.HostPresence); err != nil {
			return -1, err
		}
	}
	if requested != "" {
		log.Printf("restore: executor requested=%s selected=%s source=snapshot", requested, opts.Executor)
	}
	if opts.Executor == executor.GVisor {
		ctx = diskpolicy.WithOpaque(ctx)
		if opts.SnapshotPath == "" || len(opts.LiveFrom) > 0 || len(opts.LiveFiles) > 0 || len(opts.LiveRefs) > 0 {
			return -1, errors.New("gvisor restore requires a local snapshot without Live")
		}
		if opts.HostCfg.Boot.Runtime == "" {
			return -1, errors.New("gvisor requires a trusted host boot.runtime binding")
		}
		_, sentryBuild, err = sandbox.ProbeSentry(ctx)
		if err != nil {
			return -1, err
		}
	} else if opts.CHBinary == "" {
		opts.CHBinary = "cloud-hypervisor"
		if requested != "" {
			if override := os.Getenv("SANDBOX_CH_PATH"); override != "" {
				opts.CHBinary = override
			} else {
				opts.CHBinary, err = util.LocateBinary(opts.CHBinary)
				if err != nil {
					return -1, fmt.Errorf("KVM restore requires cloud-hypervisor: %w", err)
				}
			}
		}
	}
	for i, raw := range memoryConfig.FromRefs {
		if opts.Executor == executor.GVisor && strings.HasPrefix(raw, "live://") {
			return -1, errors.New("gvisor: Live memory parents are unsupported")
		}
		memoryConfig.FromRefs[i], err = opts.storage.ScopeLiveRef(raw)
		if err != nil {
			return -1, err
		}
	}

	sandboxSource, err := openReferencedSandbox(ctx, memoryConfig.SandboxRef, opts)
	if err != nil {
		return -1, fmt.Errorf("open snapshot.cfg sandbox_ref: %w", err)
	}
	defer sandboxSource.Root.Close()
	opts = sandboxSource.opts
	opts, sandboxSource, releaseCheckpoint, err := prepareRestoreCheckpoint(ctx, opts, sandboxSource)
	if err != nil {
		return -1, err
	}
	defer func() {
		retErr = errors.Join(retErr, releaseCheckpoint())
		if retErr != nil {
			code = -1
		}
	}()
	opts.ArtifactRelativeDir = sandboxSource.RelativeDir
	sourcebind.ApplyDefaultBootBindings(opts.HostCfg, sandboxSource.Root.Portable, sandboxSource.RelativeDir)
	merged, c0, err := config.ForExecutor(opts.Executor).ApplyRestoreRules(sandboxSource.Root.Portable, opts.HostCfg, opts.HostPresence)
	if err != nil {
		return -1, err
	}
	if err := c0.ValidateCapturedDiskCapabilities(); err != nil {
		return -1, err
	}
	snapCfg := *merged
	// This text belongs only to this handoff. Do not propagate it into
	// the running host's configuration or future checkpoint descriptions.
	networkFiles := snapCfg.Restore.NetworkFiles.Proto()
	snapCfg.Restore.NetworkFiles = nil
	sentry := opts.Executor == executor.GVisor
	if opts.ReconfigureSentryNetwork && (!sentry || !sentrynet.Enabled(snapCfg.Network)) {
		return -1, errors.New("network reconfiguration requires a gvisor snapshot with a TAP")
	}
	if opts.OnSentryNetworkReady != nil && (!sentry || !sentrynet.Enabled(snapCfg.Network)) {
		return -1, errors.New("network activation requires gvisor and a TAP")
	}
	var memorySize uint64
	if sentry {
		if err := sandbox.ValidateSentryLaunch(&snapCfg, opts.Forwards); err != nil {
			return -1, err
		}
		if err := validateRestoreNetworkTopology(c0.Network.Enabled, sentrynet.Enabled(snapCfg.Network)); err != nil {
			return -1, err
		}
		if snapCfg.Resources.Control.Controller != "" {
			return -1, errors.New("gvisor restore requires static resource control")
		}
		info, size, err := inspectSentry(&snapCfg, snapshotRoot, sentryBuild)
		if err != nil {
			return -1, err
		}
		opts.sentry = &info
		memorySize = size
	}

	// The running guest kernel is already captured in Snapshot S. Only the
	// external runtime PMEM backing must be rebound to matching local content.
	runtimePath, err := ResolveRuntimeBinding(ctx, snapCfg.Boot.Runtime, c0.Boot.Runtime)
	if err != nil {
		return -1, err
	}
	snapCfg.Boot.Runtime = "file://" + runtimePath
	if c0.IsCheckpoint() {
		err = config.BindCheckpointDiskGraph(&snapCfg, sandboxSource.RelativeDir)
	} else {
		err = config.BindPortableDiskGraph(&snapCfg, sandboxSource.RuntimeRef, sandboxSource.RelativeDir)
	}
	if err != nil {
		return -1, fmt.Errorf("Sandbox source binding: %w", err)
	}

	if opts.EnableCheckpoint || opts.CurrentRun != nil {
		bases, err := c0.Checkpointed(sandboxSource.PortableRef)
		if err != nil {
			return -1, err
		}
		opts.checkpointPlan, err = sandbox.PrepareCheckpointDiskPlan(&snapCfg, bases, filepath.Join(sandbox.DefaultBaseDir(opts.BaseRoot, opts.PathID), "checkpoint"), opts.checkpointReopen)
		if opts.checkpointPlan != nil {
			opts.checkpointPlan.Ordinary = !opts.EnableCheckpoint
			opts.checkpointPlan.SetFollower(opts.checkpointFollower)
		}
		if err != nil {
			return -1, err
		}
	}
	if err := preflightRestoreDiskGraph(ctx, &snapCfg, opts, sandboxSource.RelativeDir, diffCustomerKey); err != nil {
		return -1, fmt.Errorf("restore disk graph preflight: %w", err)
	}

	logf := func(format string, a ...any) { log.Printf("[sandbox-ctl run --restore] "+format, a...) }
	startUnixNs := time.Now().UnixNano()
	runtimeMemoryRef := root.selfRef
	memoryRef, err := manifest.ParseRef(runtimeMemoryRef)
	if err != nil {
		return -1, fmt.Errorf("snapshot memory binding: %w", err)
	}
	runtimeMemoryRef = memoryRef.Base().String()
	selfRef := runtimeMemoryRef
	if root.bundleRoot != "" {
		selfRef = "manifest://" + root.bundleRoot
	}
	var bundleSource *sandbox.BundleSourceBinding
	if root.bundleReader != nil {
		physicalRef, physicalPath, sourceErr := fileBundleSource(opts.SnapshotPath, opts.SnapshotRef)
		if sourceErr != nil {
			return -1, fmt.Errorf("Bundle source provenance: %w", sourceErr)
		}
		bundleSource = &sandbox.BundleSourceBinding{
			RootRef: physicalRef, RootPath: physicalPath, Refs: root.bundleReader.Refs(),
			Reader: root.bundleReader, Fetcher: root.bundleFetcher,
		}
	}
	memoryBinding := &sandbox.MemorySourceBinding{
		SnapshotRef: selfRef, RuntimeRef: runtimeMemoryRef,
		FromRefs: append([]string(nil), memoryConfig.FromRefs...), BundleSource: bundleSource,
	}
	if opts.SnapshotPath != "" {
		memoryBinding.RelativeDir = filepath.Dir(opts.SnapshotPath)
	}

	runDir := filepath.Join(opts.RuntimeRoot, pathID)
	chSock := filepath.Join(runDir, "ch.sock")
	uffdSock := filepath.Join(runDir, "uffd.sock")
	stateDir := filepath.Join(runDir, "snap-state")

	// UFFD sees only S's memory prefix. The strict reader derives this section
	// from ZIP geometry, so config/state bytes can never be exposed as RAM.
	selfStream := snapshotRoot.Memory
	totalSize := root.size
	if root.bundleRoot != "" {
		logf("local Manifest Bundle: root=%s bundle_size=%d", root.bundleRoot, totalSize)
	} else if opts.SnapshotManifestKey != "" {
		logf("manifest snapshot: key=%s bundle_size=%d", opts.SnapshotManifestKey, totalSize)
	}

	declaredCap, err := snapCfg.CapacityMemoryBytes()
	if err != nil {
		return -1, fmt.Errorf("referenced Sandbox capacity: %w", err)
	}
	if err := sandbox.ValidateCheckpointCapacity(&snapCfg, opts.EnableCheckpoint); err != nil {
		return -1, err
	}
	var diskReadOnly []bool
	var diskSocks []string
	var balTarget, balCurrent, safeTarget uint64
	var balOk bool
	snapCap, budgetAtSnapshot := declaredCap, declaredCap
	if !sentry {
		snapshotHasNetwork, err := snapshotConfigHasNetwork(snapshotRoot.ConfigJSON)
		if err != nil {
			return -1, err
		}
		if snapshotHasNetwork != c0.Network.Enabled {
			return -1, fmt.Errorf("snapshot CH network topology=%t conflicts with Sandbox network.enabled=%t", snapshotHasNetwork, c0.Network.Enabled)
		}
		hostHasNetwork := snapCfg.Network.TAP != "" || snapCfg.Network.TapFD != nil
		if err := validateRestoreNetworkTopology(c0.Network.Enabled, hostHasNetwork); err != nil {
			return -1, err
		}

		// Device sockets and roles in CH --disk order: every overlay expands to a
		// read-only EROFS base followed by a writable ext4 upper; every single disk
		// is one writable ext4 device. Both count and per-slot role must match S.
		diskReadOnly = make([]bool, 0, 1+2*len(snapCfg.Boot.Disks))
		appendDiskRoles := func(single bool) {
			if !single {
				diskReadOnly = append(diskReadOnly, true)
			}
			diskReadOnly = append(diskReadOnly, false)
		}
		appendDiskRoles(snapCfg.SingleDisk())
		for i := range snapCfg.Boot.Disks {
			appendDiskRoles(snapCfg.Boot.Disks[i].Single())
		}
		diskSocks = make([]string, len(diskReadOnly))
		for i := range diskSocks {
			diskSocks[i] = filepath.Join(runDir, fmt.Sprintf("blk%d.sock", i))
		}

		// CH snapshot config is the Capacity authority. The referenced Sandbox E
		// portable config must describe the exact captured CPU topology and memory
		// byte domain, but it is not used to infer CH's restored shape.
		if err := validateSnapshotVCPUTopology(snapshotRoot.ConfigJSON, snapCfg.Resources.Capacity.CPU); err != nil {
			return -1, err
		}
		snapCap, err = chmemory.CapacityFromVMConfig(snapshotRoot.ConfigJSON)
		if err != nil {
			return -1, fmt.Errorf("snapshot CH capacity: %w", err)
		}
		if err := validateMemoryMapping(snapshotRoot.ConfigJSON, snapshotRoot.StateJSON, snapCap); err != nil {
			return -1, err
		}
		if declaredCap != snapCap {
			return -1, fmt.Errorf("snapshot Capacity mismatch: CH memory zones=%d Sandbox=%d", snapCap, declaredCap)
		}
		if snapshotRoot.Memory.Size() != snapCap {
			return -1, fmt.Errorf("snapshot memory payload size=%d does not match CH capacity=%d", snapshotRoot.Memory.Size(), snapCap)
		}
		if snapCap > uint64(^uint(0)>>1) {
			return -1, fmt.Errorf("restore Capacity %d exceeds host addressable memory size", snapCap)
		}
		balTarget, balCurrent, balOk, err = parseBalloonFromState(snapshotRoot.StateJSON)
		if err != nil {
			return -1, fmt.Errorf("parse balloon from state.json: %w", err)
		}
		if balOk {
			if err := resctl.ValidateBalloonSize(snapCap, balTarget); err != nil {
				return -1, fmt.Errorf("snapshot balloon target: %w", err)
			}
			if err := resctl.ValidateBalloonSize(snapCap, balCurrent); err != nil {
				return -1, fmt.Errorf("snapshot balloon current: %w", err)
			}
		}
		settledHeadroom, err := snapCfg.AllocatableMemoryBytes()
		if err != nil {
			return -1, fmt.Errorf("restore settled headroom: %w", err)
		}
		if err := validateRestoreBalloonControl(snapCap, settledHeadroom, balOk); err != nil {
			return -1, err
		}
		budgetAtSnapshot = deriveBudgetAtSnapshot(snapCap, balTarget, balCurrent, balOk)
		if err := validateBudgetAtSnapshot(snapCap, budgetAtSnapshot); err != nil {
			return -1, err
		}
		safeTarget = 0
		if balOk {
			safeTarget = min(balTarget, balCurrent)
		}

		memorySize = snapCap
	}
	// Open and strictly validate every memory parent before creating run-dir,
	// cgroup, controller lease, network provider, memfd, or VM state. Keep these
	// exact streams for the later UFFD chain so validation and use cannot race a
	// second lookup of the same ref.
	parentMemoryLayers, err := openMemoryParentLayers(ctx, memoryConfig.FromRefs, opts, memorySize)
	if err != nil {
		return -1, err
	}
	defer func() {
		for i := len(parentMemoryLayers) - 1; i >= 0; i-- {
			if closeErr := parentMemoryLayers[i].Close(); closeErr != nil {
				logf("from_refs[%d] close: %v", i, closeErr)
			}
		}
	}()
	if liveOwner := opts.storage.LiveOwner(); liveOwner != nil {
		if err := liveOwner.Seal(ctx, opts.RuntimeRoot); err != nil {
			return -1, err
		}
	}

	// Resolve holes before exporting the private page stream. The exact
	// preflight readers remain pinned through the executor's exit.
	memLayers := append([]fetch.Stream{selfStream}, parentMemoryLayers...)
	layered := fetch.NewLayered(memLayers...)
	var images *gvisorstate.Images
	var source uffd.SnapshotReader
	if sentry {
		images, err = openSentryImages(ctx, snapshotRoot, opts.sentry.Build, layered)
	} else {
		source, err = uffd.NewStreamSnapshotSource(layered, snapCap)
	}
	if err != nil {
		return -1, fmt.Errorf("snapshot source: %w", err)
	}
	logf("snapshot source: %d memory layer(s)", len(memLayers))
	// Preserve both snapshot sides. SafeTarget normalization is deliberately
	// deferred until restore ACK and MUX establishment.
	var balloonCtl *resctl.BalloonController
	if balOk {
		balloonCtl = resctl.NewBalloonController(chSock, snapCap, snapCfg.CHApiDeadline(), logf)
		if err := balloonCtl.SeedRestoredState(balTarget, balCurrent); err != nil {
			return -1, err
		}
	}

	// Rewrite and validate CH's captured paths before cgroup/controller/network
	// side effects. Only after every deterministic format/topology/capacity check
	// succeeds do we create the run directory and persist immutable C0.
	var rewritten []byte
	var netDevID string
	if !sentry {
		vsockSock := filepath.Join(runDir, "vsock.sock")
		rewritten, netDevID, err = rewriteConfigPaths(snapshotRoot.ConfigJSON, pathRewrite{
			UffdSocket:   uffdSock,
			DiskSocks:    diskSocks,
			DiskReadOnly: diskReadOnly,
			APISock:      chSock,
			VsockSock:    vsockSock,
			TargetTap:    snapCfg.Network.TAP,
			IsTapFD:      snapCfg.Network.TapFD != nil,
			RuntimePath:  runtimePath,
			NetworkQoS:   snapCfg.Resources.Network,
		})
		if err != nil {
			return -1, fmt.Errorf("rewrite config.json: %w", err)
		}
	}
	identity, err := runidentity.Acquire(runDir, opts.SandboxID)
	if err != nil {
		return -1, fmt.Errorf("restore runtime identity: %w", err)
	}
	defer identity.Close()
	defer identity.RemoveRunDir()
	if !sentry {
		if err := os.MkdirAll(stateDir, 0o755); err != nil {
			return -1, err
		}
	}
	if _, err := config.WritePortableSandboxConfig(runDir, c0); err != nil {
		return -1, fmt.Errorf("write immutable C0: %w", err)
	}
	if !sentry {
		if err := os.WriteFile(filepath.Join(stateDir, "state.json"), snapshotRoot.StateJSON, 0o644); err != nil {
			return -1, err
		}
		if err := os.WriteFile(filepath.Join(stateDir, "config.json"), rewritten, 0o644); err != nil {
			return -1, err
		}

	}
	// Cgroup setup must use the resolved snapshot Capacity, not a host-only
	// preflight value. memory.high remains max until the first trusted report.
	setupCgroup := resctl.SetupCgroupForConfig
	if sentry {
		setupCgroup = resctl.SetupGVisorCgroup
	}
	cg, err := setupCgroup(&snapCfg)
	if err != nil {
		return -1, fmt.Errorf("cgroup: %w", err)
	}
	if cg.Active() {
		logf("cgroup limits set: %s (executor in cgroup, sandbox-ctl outside)", cg.Path)
	}
	defer func() { _ = cg.Cleanup() }()

	// Publish the immutable lifecycle lease only when every snapshot field
	// needed by Admit is available. A stalled manifest fetch must not appear
	// to restart inventory as a live, full-capacity sandbox that cannot yet
	// StateSync because it has never been admitted.
	hookOptions := resctl.ControllerHookOptions{
		SocketPath: opts.HostCfg.Resources.Control.Controller,
		CgroupPath: cg.LocalPath(),
		SandboxID:  opts.SandboxID,
		Context:    sandbox.ControllerWorkContext(ctx),
		Logf:       logf,
	}
	hooks, err := resctl.NewControllerHooks(hookOptions, &snapCfg)
	if err != nil {
		return -1, fmt.Errorf("controller dial: %w", err)
	}
	defer hooks.Release("normal")
	initialBudget, err := hooks.Admit(opts.SandboxID, budgetAtSnapshot)
	if err != nil {
		return -1, fmt.Errorf("controller admit: %w", err)
	}
	if initialBudget != budgetAtSnapshot {
		return -1, fmt.Errorf("restore initial Budget=%d, require BudgetAtSnapshot=%d", initialBudget, budgetAtSnapshot)
	}
	var memoryCtl *resctl.MemoryController
	if sentry {
		logf("gvisor restore: captured budget=%d initial reservation=%d MemoryFile=%d", opts.sentry.Budget, initialBudget, memorySize)
		memoryCtl, err = resctl.NewGVisorMemoryController(resctl.MemoryControllerOptions{Config: &snapCfg, CgroupPath: cg.LocalPath(), InitialBudget: initialBudget, Logf: logf})
	} else {
		logf("restore BudgetAtSnapshot reserved=%d (balloon target/current=%d/%d)", budgetAtSnapshot, balTarget, balCurrent)
		memoryCtl, err = resctl.NewMemoryController(resctl.MemoryControllerOptions{
			Config: &snapCfg, CgroupPath: cg.LocalPath(), Balloon: balloonCtl,
			Reservation: hooks, InitialBudget: initialBudget, Logf: logf,
		})
	}
	if err != nil {
		return -1, fmt.Errorf("memory controller: %w", err)
	}
	prefetch := startMemoryPrefetch(ctx, prefetchMode, opts.SnapshotManifestKey, root.stream, len(memLayers)-1, logf)
	// Close is a lifetime boundary for fetch.Stream. Register this after every
	// memory-layer Close defer so cancellation and join always run first.
	defer prefetch.Stop()

	cacheSize, maxDirtySize, err := snapCfg.Resources.DiffCOW.Bytes()
	if err != nil {
		return -1, err
	}
	diskLimits, err := snapCfg.Resources.DiffCOW.Limits()
	if err != nil {
		return -1, err
	}
	idleAfter, err := snapCfg.Resources.DiffCOW.CacheIdleDuration()
	if err != nil {
		return -1, err
	}
	cowCache, stopCache, err := resctl.NewCacheWithBudget(ctx, hooks, cacheSize, maxDirtySize, diskLimits.PerDisk.MaxDirtySize, idleAfter)
	if err != nil {
		return -1, err
	}
	defer func() {
		retErr = errors.Join(retErr, cowCache.Close())
		if retErr != nil {
			code = -1
		}
	}()
	defer stopCache()
	disks, cleanupDisks, err := reconstructRestoreDisks(ctx, opts, diffCustomerKey, &snapCfg, logf, cowCache)
	if err != nil {
		return -1, err
	}
	defer func() {
		retErr = errors.Join(retErr, cleanupDisks())
		if retErr != nil {
			code = -1
		}
	}()
	if opts.CurrentRun != nil {
		if opts.CurrentRun.SandboxID != opts.SandboxID {
			return -1, errors.New("current disk retention requires matching sandbox identity")
		}
		storage, err := opts.borrowStorage()
		if err != nil {
			return -1, err
		}
		capacities := make([]int64, len(disks))
		for i, disk := range disks {
			if disk.Cow == nil && i > 0 && snapCfg.Boot.Disks[i-1].Unbound() {
				capacities[i], err = snapCfg.Boot.Disks[i-1].Slot.Capacity()
				if err != nil {
					return -1, err
				}
				continue
			}
			capacities[i] = disk.Cow.Size()
		}
		provenance := sandbox.RunOptions{SourceBinding: &sandbox.RunSourceBinding{SandboxRef: sandboxSource.PortableRef, RuntimeRef: sandboxSource.RuntimeRef, RelativeDir: sandboxSource.RelativeDir, BundleSource: firstBundleSource(sandboxSource.bundleSource, bundleSource)}, BundleReader: firstBundleReader(sandboxSource.bundleReader, root.bundleReader), BundleFetcher: firstBundleFetcher(sandboxSource.bundleFetcher, root.bundleFetcher), Fetcher: opts.Fetcher}
		err = sandbox.RetainCurrentDiskPlan(ctx, storage, opts.checkpointOwner, opts.CurrentRun, &snapCfg, c0, sandboxSource.PortableRef, opts.checkpointPlan, capacities, opts.RefLocations, provenance)
		if err == nil && !opts.EnableCheckpoint {
			for _, d := range disks {
				if d.Cow != nil {
					if e := d.Cow.WaitMaterialized(ctx); e != nil {
						err = errors.Join(err, e)
					}
				}
			}
			if err == nil {
				err = storage.SealCurrentDisks(opts.checkpointOwner, *opts.CurrentRun)
			}
		}
		err = errors.Join(err, storage.Close())
		if err != nil {
			return -1, err
		}
	}

	if f := opts.checkpointPlan.Following(); f != nil {
		f.Start()
		defer f.Stop()
	}
	// Sentry always needs a new queue (including for a TAP by name). Rebind
	// the saved identity before restoring sockets. For virtio-net, re-acquire the host
	// side for this restore. tapfd mode re-runs
	// the configured handoff (https://github.com/kuasar-sandbox/connector/blob/main/docs/tapfd.md#persistent-provider-socket-normative, idempotent) for a fresh queue
	// fd, passed to CH via --restore net_fds; tap-name mode lets CH reopen the
	// named tap rebound in the per-restore config.json (sandboxer#161). The merged
	// metadata also yields the NetworkSpec the guest re-applies flush-and-replace
	// (clone takes a fresh L3 identity; the MAC stays the snapshot's, so the
	// provider must use a stable per-port MAC — see https://github.com/kuasar-sandbox/connector/blob/main/docs/tapfd.md#lifetime-and-idempotency).
	var tapFile, netnsFile *os.File
	var metaMAC, metaIP string
	if sentry && sentrynet.Enabled(snapCfg.Network) {
		if snapCfg.Network.TAP != "" {
			if err := sandbox.VerifyTAP(snapCfg.Network.TAP); err != nil {
				return -1, err
			}
		}
		f, meta, err := sentrynet.Acquire(ctx, snapCfg.Network)
		if err != nil {
			return -1, err
		}
		tapFile = f
		defer tapFile.Close() // fallback if runsc fails before taking ownership
		if err := sentrynet.ValidateLaunch(snapCfg.Network, meta.IP); err != nil {
			return -1, err
		}
		metaMAC = meta.MAC
	} else if snapCfg.Network.TapFD != nil {
		f, nsf, meta, err := tapfd.AcquireConfig(ctx, snapCfg.Network.TapFD)
		if err != nil {
			return -1, fmt.Errorf("tapfd handoff: %w", err)
		}
		tapFile = f
		defer tapFile.Close()
		netnsFile = nsf // non-nil only if the provider's tap is netns-isolated
		if netnsFile != nil {
			defer netnsFile.Close()
		}
		metaMAC, metaIP = meta.MAC, meta.IP
		logf("tapfd: received tap fd for restore (mac=%s ip=%s netns=%t)", meta.MAC, meta.IP, netnsFile != nil)
	}
	netMAC, netSpec := snapCfg.Network.Effective(metaMAC, metaIP)
	if sentry {
		netSpec = sentrynet.Guest(snapCfg.Network)
	}

	// The shared back-half (memfd, uffd va_report handler, vhost-blk
	// backends, the launch server — incl. the guest→host mem_report /
	// app_exited channel that was missing on the restore path — pinger,
	// ctl.sock, signal escalation, stats) lives in sandbox.ServeAndWait.
	// Restore supplies: a snapshot uffd Source (not ZeroSource), a
	// placeholder launch spec (the guest does NOT re-hello after a
	// restore, so WireLaunchMUX=false — the stdio MUX is re-established
	// by PostSpawn over the reverse channel), and a settle protocol of
	// waitAPI → /vm.resume → restore{epoch} → local restore normalization.
	return sandbox.ServeAndWait(sandbox.VMParams{
		Executor: opts.Executor, SentryImages: images,
		ReconfigureSentryNetwork: opts.ReconfigureSentryNetwork,

		BaseDir:     sandbox.DefaultBaseDir(opts.BaseRoot, opts.PathID),
		RunID:       opts.RunID,
		DiskStorage: opts.storage, DiskCache: cowCache, DiskCurrentRun: opts.CurrentRun, DiskPlan: opts.checkpointPlan,
		DiskIO:             sandbox.NewDiskIOController(diskLimits),
		EnableCheckpoint:   opts.EnableCheckpoint,
		CheckpointMode:     opts.CheckpointMode,
		HolderExecutable:   opts.HolderExecutable,
		CheckpointOwner:    opts.checkpointOwner,
		Balloon:            balloonCtl,
		Ctx:                ctx,
		SandboxID:          opts.SandboxID,
		RunDir:             runDir,
		Logf:               logf,
		StdioMode:          opts.StdioMode,
		PingFatalThreshold: opts.PingFatalThreshold,
		StartUnixNs:        startUnixNs,
		StatsJSONPath:      opts.StatsJSONPath,
		StatsInterval:      opts.StatsInterval,
		VAReportDeadline:   opts.HostCfg.VAReportDeadline(),
		PingTimeout:        opts.HostCfg.PingDeadline(),
		AppNotifyDeadline:  opts.HostCfg.AppNotifyDeadline(),

		CapBytes:   int64(snapCap),
		UffdSource: source,
		Disks:      disks,

		LaunchSpec:    &proto.LaunchSpec{},
		WireLaunchMUX: false,
		Hooks:         hooks,
		Memory:        memoryCtl,

		TapFile:   tapFile, // CH TAPFD uses fd 4. Sentry appends the queue after image FDs.
		NetMAC:    netMAC,
		NetnsFile: netnsFile, // non-nil → launch CH inside the tap's netns

		SnapCfg:         &snapCfg,
		PortableConfig:  c0,
		SourceBinding:   restoredRunSourceBinding(sandboxSource, bundleSource),
		MemoryBinding:   memoryBinding,
		ManifestCfg:     opts.ManifestCfg,
		Fetcher:         opts.Fetcher,
		BundleReader:    firstBundleReader(sandboxSource.bundleReader, root.bundleReader),
		BundleFetcher:   firstBundleFetcher(sandboxSource.bundleFetcher, root.bundleFetcher),
		RefLocations:    opts.RefLocations,
		CustomerKeyFn:   opts.CustomerKeyFn,
		LocalCodec:      opts.LocalCodec,
		LocalRequired:   opts.LocalRequired,
		Forwards:        opts.Forwards,
		Cgroup:          cg,
		NotifyReadiness: opts.NotifyReadiness,

		BuildCmd: func(e sandbox.CmdEnv) (*exec.Cmd, func(), error) {
			if sentry {
				return nil, nil, errors.New("gvisor: unexpected CH command request")
			}
			// CH 51 `--restore source_url=file://<dir>` replaces
			// --kernel/--vsock; --console/--serial are restored from the
			// snapshot bundle (taken with `--console tty --serial off`),
			// so we don't repeat them. consoleArg is unused here.
			cmd := exec.CommandContext(sandbox.VMLifecycleContext(ctx), opts.CHBinary)
			_, cleanup, err := opts.StdioMode.SetupCHStdio(cmd)
			if err != nil {
				return nil, nil, fmt.Errorf("stdio: %w", err)
			}
			restoreArg := "source_url=file://" + stateDir
			if e.TapFDNum > 0 {
				// CH can't serialize fds, so the snapshot's net fd is dead;
				// re-bind the fresh tap queue fd (CH fd 4) to the restored net
				// device via net_fds.
				// net_fds is a CH Tuple<String,Vec<u64>>: the whole value is
				// bracket-wrapped, each entry is <net-id>@<fd-list>. Single
				// net with one fd → [<netDevID>@[N]].
				restoreArg += fmt.Sprintf(",net_fds=[%s@[%d]]", netDevID, e.TapFDNum)
			}
			cmd.Args = append(cmd.Args, "--api-socket", e.CHSock, "--restore", restoreArg)
			logf("spawning %s --api-socket %s --restore %s", opts.CHBinary, e.CHSock, restoreArg)
			return cmd, cleanup, nil
		},

		// Restore settle (docs/runtime.md#restore T11-T15): wait until vm.info
		// proves VmRestore completed in Paused state, then use /vm.resume
		// to release the vCPUs from the snapshot point,
		// then notify the guest (restore{epoch=1}) and turn that
		// reverse-channel conn into the stdio MUX. Synchronous — a
		// non-nil return aborts the run (ServeAndWait kills CH); we
		// don't hand back a sandbox whose guest agent is unreachable.
		PostSpawn: func(pc sandbox.PostSpawnCtx) error {
			if !sentry {
				if err := chapi.WaitReady(pc.Ctx, pc.CHSock, opts.HostCfg.APIReadyDeadline()); err != nil {
					return fmt.Errorf("ch api not ready: %w", err)
				}
				if err := (chapi.Client{Sock: pc.CHSock, RespDeadline: opts.HostCfg.CHApiDeadline()}).ResumeContext(pc.Ctx); err != nil {
					return fmt.Errorf("vm.resume: %w", err)
				}
				pc.Logf("VM resumed, vCPU running")

			}
			if sentry && tapFile != nil {
				if err := sentrynet.Activate(pc.Ctx, opts.OnSentryNetworkReady); err != nil {
					return err
				}
			}
			tRestore := time.Now()
			// 0 = no forced timeout: DialRaw needs a finite value, so fall back
			// to noForcedTimeout (effective-infinity; cancellation still flows
			// via pc.Ctx → CH teardown closing the vsock conn).
			restoreDeadline := opts.HostCfg.RestoreDeadline()
			if restoreDeadline <= 0 {
				restoreDeadline = config.NoForcedTimeout
			}
			muxSpec, err := openAndEstablishRestoreMUX(func() (net.Conn, proto.StdioSpec, error) {
				return guestlink.OpenMUXViaRestoreFilesContext(pc.Ctx, pc.Pinger.Client, 1, netSpec, networkFiles, restoreDeadline)
			}, pc.EstablishMUX, pc.NotifyReady)
			if err != nil {
				return err
			}
			pc.Logf("restore notify acked in %dµs (stdio MUX re-established: tty=%v); starting ping ticker",
				time.Since(tRestore).Microseconds(), muxSpec.TTY)
			pc.Pinger.Start(pc.Ctx)
			// Settled is only the node reservation lifecycle fact. Publish it as
			// soon as ACK + MUX establishes the restored sandbox; it must not be
			// delayed by, or made conditional on, sandbox-local CH normalization.
			if pc.Hooks != nil {
				if err := pc.Hooks.Settled(); err != nil {
					pc.Logf("settled: %v (continuing)", err)
				}
				if pc.Hooks.Enabled() {
					pc.Hooks.StartHeartbeat(pc.Ctx, 5*time.Second)
				}
			}
			// ACK + MUX is the local safety boundary. SafeTarget normalization
			// is separate from steady policy and reports remain closed until it
			// is confirmed. Failure is retained for forward retry.
			if pc.Memory != nil {
				if err := pc.Memory.StartRestore(pc.Ctx, safeTarget); err != nil {
					pc.Logf("restore memory normalization: %v (retrying)", err)
				}
				pc.Memory.StartSensor(pc.Ctx)
			}
			return nil
		},
	})
}

func validateRestoreSandboxID(sandboxID string) error {
	if err := sandbox.ValidatePathID(sandboxID); err != nil {
		return fmt.Errorf("restore: sandbox id %q must be one non-empty path component", sandboxID)
	}
	return nil
}

// openAndEstablishRestoreMUX is the restore readiness barrier after CH API
// readiness and /vm.resume: OpenMUXViaRestore returns only after restore_ack,
// which updated guests send only after thaw and execution-gate reopening.
// The host MUX must also be established before ready is emitted. The pinger,
// balloon, settled hook, heartbeat, and sensor deliberately remain outside.
func openAndEstablishRestoreMUX(
	open func() (net.Conn, proto.StdioSpec, error),
	establish func(net.Conn, proto.StdioSpec) error,
	notifyReady func(),
) (proto.StdioSpec, error) {
	conn, spec, err := open()
	if err != nil {
		return proto.StdioSpec{}, fmt.Errorf("notify restore: %w (guest agent unreachable)", err)
	}
	if err := establish(conn, spec); err != nil {
		// EstablishMUX did not take ownership on failure.
		_ = conn.Close()
		return proto.StdioSpec{}, fmt.Errorf("stdio MUX bridge: %w", err)
	}
	if notifyReady != nil {
		notifyReady()
	}
	return spec, nil
}

// reconstructRestoreDisks owns the complete root/data-disk handoff. The source
// pins must survive every writer open, including a failure on the last disk.
// Only after all writers and their cleanups are registered may they be released.
// Disk provenance comes from E/C0; S contributes no disk fields.
func reconstructRestoreDisks(ctx context.Context, opts Options, key [32]byte, cfg *config.SandboxConfig, logf func(string, ...any), cache *diffstore.Cache) (_ []sandbox.DiskBackend, cleanup func() error, retErr error) {
	var closes []func() error
	cleanup = sync.OnceValue(func() error {
		var err error
		for i := len(closes) - 1; i >= 0; i-- {
			err = errors.Join(err, closes[i]())
		}
		return err
	})
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, cleanup())
		}
	}()
	roots := []*config.RootConfig{&cfg.Boot.Root}
	for i := range cfg.Boot.Disks {
		roots = append(roots, &cfg.Boot.Disks[i].RootConfig)
	}
	disks := make([]sandbox.DiskBackend, 0, len(roots))
	for i, root := range roots {
		if err := ctx.Err(); err != nil {
			return nil, cleanup, err
		}
		single := root.Single()
		top, chain := root.Base, append([]string(nil), root.BaseFromRefs...)
		diffURI := root.Diff
		if !single {
			top, chain = root.Overlay.Base, append([]string(nil), root.Overlay.BaseFromRefs...)
			diffURI = root.Overlay.Diff
		}
		diskKey := "overlay"
		if i != 0 {
			diskKey = fmt.Sprintf("disk%d", i-1)
		}
		if i > 0 && cfg.Boot.Disks[i-1].Unbound() {
			disks = append(disks, sandbox.DiskBackend{Slot: true})
			continue
		}
		pure := i > 0 && cfg.Boot.Disks[i-1].PureBlock
		disk, closeDisk, err := reconstructDisk(ctx, opts, key, single, top, chain, root.Base, diffURI, diskKey, logf, cache, pure)
		disk.Slot = i > 0 && cfg.Boot.Disks[i-1].Slot != nil
		if err != nil {
			return nil, cleanup, err
		}
		closes = append(closes, closeDisk)
		disks = append(disks, disk)
	}
	if err := ctx.Err(); err != nil {
		return nil, cleanup, err
	}
	if opts.checkpointReleaseSources != nil {
		if err := opts.checkpointReleaseSources(); err != nil {
			return nil, cleanup, fmt.Errorf("restore: release Checkpoint sources: %w", err)
		}
	}
	return disks, cleanup, nil
}

// reconstructDisk rebuilds one logical disk for restore: the read-only base is
// [captured top] ++ chain (docs/block-storage.md#layered-reads) layered into a Stream; a FRESH writable CoW is
// built on top (single mode: this IS the disk; overlay mode: the ext4 upper).
// In overlay mode the erofs base (erofsBaseURI) is opened as the ro device.
// capturedTop/chain come from Sandbox E's portable disk graph;
// diffURI comes from the restore host binding (or the auto-default
// <sid>.<diskKey>.diff).
// The returned cleanup closes the readers/CoW and removes an auto-created diff.
func reconstructDisk(ctx context.Context, opts Options, diffCustomerKey [32]byte, single bool, capturedTop string, chain []string, erofsBaseURI, diffURI, diskKey string, logf func(string, ...any), cowCache *diffstore.Cache, pure ...bool) (sandbox.DiskBackend, func() error, error) {
	var db sandbox.DiskBackend
	var closers []func() error
	cleanup := func() error {
		var err error
		for i := len(closers) - 1; i >= 0; i-- {
			err = errors.Join(err, closers[i]())
		}
		return err
	}
	fail := func(e error) (sandbox.DiskBackend, func() error, error) {
		return sandbox.DiskBackend{}, nil, errors.Join(e, cleanup())
	}
	db.Overlay = !single

	// Layered ro base: [captured top] ++ chain.
	logf("disk %s image: opening captured top", diskKey)
	refs := append([]string{capturedTop}, chain...)
	var baseReader diffstore.BlockReader
	var err error
	if capturedTop != "" {
		if len(pure) > 0 && pure[0] {
			if opts.storage == nil {
				return fail(errors.New("pure disk restore requires process storage"))
			}
			source := config.DiskV1{Kind: "disk", Version: 1, Base: capturedTop, BaseFromRefs: chain}
			baseReader, _, _, err = sandbox.OpenDiskV1Source(ctx, source, opts.storage, opts.RefLocations)
		} else {
			baseReader, err = openLayeredDiskBase(ctx, refs, func(ctx context.Context, raw string) (fetch.Stream, error) { return openDiskRefStream(ctx, raw, opts) })
		}
		if err != nil {
			return fail(fmt.Errorf("%s: open base: %w", diskKey, err))
		}
		closers = append(closers, baseReader.Close)
	} else if opts.checkpointPlan == nil || len(opts.checkpointReopen) == 0 {
		return fail(errors.New("restore disk has no captured base"))
	}

	// Fresh writable diff. Empty URI → auto-default (ours to remove).
	if diffURI == "" {
		baseDir := sandbox.DefaultBaseDir(opts.BaseRoot, opts.PathID)
		if err := os.MkdirAll(baseDir, 0o755); err != nil {
			return fail(fmt.Errorf("%s: mkdir base dir: %w", diskKey, err))
		}
		diffURI = sandbox.DefaultDiskDiffURI(baseDir, opts.SandboxID, diskKey)
		_, p, _ := config.SchemeAndPath(diffURI)
		db.OwnedDiff = true
		closers = append(closers, func() error { _ = os.Remove(p); return nil })
	}
	_, diffPath, ok := config.SchemeAndPath(diffURI)
	if !ok {
		return fail(fmt.Errorf("%s: bad diff uri: %s", diskKey, diffURI))
	}
	// Captured layers are authoritative. A host initializer must never replace
	// their contents, including when its URI names an empty filesystem.
	diffInit, err := sandbox.PrepareDiffWithStorage(ctx, diffPath, "", baseReader, opts.storage, opts.RefLocations)
	if err != nil {
		return fail(fmt.Errorf("%s: prepare diff: %w", diskKey, err))
	}
	cowOptions := []diffstore.DiskOption{diffstore.WithCache(cowCache)}
	if opts.checkpointPlan != nil {
		found := false
		for _, binding := range opts.checkpointPlan.Disks {
			if binding.Path == diffPath {
				if !opts.checkpointPlan.Ordinary {
					cowOptions = append(cowOptions, diffstore.WithCheckpoint(binding.DiffID, binding.BaseID))
				}
				found = true
				break
			}
		}
		if !found {
			return fail(errors.New("restore disk absent from checkpoint plan"))
		}
		diffInit.Existing = len(opts.checkpointReopen) != 0
	}
	if db.OwnedDiff {
		cowOptions = append(cowOptions, diffstore.WithDiscardOnClose())
	}
	if opts.LocalCodec != nil {
		cowOptions = append(cowOptions, diffstore.WithDiffEncryption(diffCustomerKey, opts.LocalRequired))
	}
	cow, err := opts.checkpointPlan.OpenDisk(ctx, diffPath, baseReader, diffInit, cowOptions...)
	if err != nil {
		return fail(fmt.Errorf("%s: open BlockCOW: %w", diskKey, err))
	}
	closers = append(closers, cow.Close)
	db.Cow, db.DiffPath = cow, diffPath

	// Overlay mode: the ro erofs base device.
	if !single {
		r, _, rerr := openEROFSBlockReader(ctx, erofsBaseURI, opts)
		if rerr != nil {
			return fail(fmt.Errorf("%s: open erofs base: %w", diskKey, rerr))
		}
		db.Reader, db.BasePath = r, erofsBaseURI
		closers = append(closers, r.Close)
	}
	return db, cleanup, nil
}

type restoreDiskStreamOpener func(context.Context, string) (fetch.Stream, error)

// openLayeredDiskBase transfers ownership of every successfully opened layer
// to one BlockReader. A partial open closes all retained streams exactly once;
// the success path closes them only through the layered reader. The top fixes
// device capacity; shorter lower layers fall through beyond their EOF.
func openLayeredDiskBase(ctx context.Context, refs []string, opener restoreDiskStreamOpener) (_ diffstore.BlockReader, retErr error) {
	if len(refs) == 0 || refs[0] == "" {
		return nil, errors.New("disk layer top is required")
	}
	if opener == nil {
		return nil, errors.New("disk layer opener is required")
	}
	streams := make([]fetch.Stream, 0, len(refs))
	defer func() {
		if retErr == nil {
			return
		}
		for i := len(streams) - 1; i >= 0; i-- {
			retErr = errors.Join(retErr, streams[i].Close())
		}
	}()
	var logicalSize uint64
	for i, raw := range refs {
		layerCtx := ctx
		if i > 0 && strings.HasPrefix(raw, "live://") {
			layerCtx = artifact.WithDeferredLiveDisk(ctx, int64(logicalSize))
		}
		stream, err := opener(layerCtx, raw)
		if err != nil {
			if stream != nil {
				streams = append(streams, stream)
			}
			return nil, fmt.Errorf("layer[%d] %q: %w", i, raw, err)
		}
		if stream == nil {
			return nil, fmt.Errorf("layer[%d] %q returned a nil stream", i, raw)
		}
		streams = append(streams, stream)
		if i == 0 {
			logicalSize = stream.Size()
			if logicalSize == 0 || logicalSize > math.MaxInt64 {
				return nil, fmt.Errorf("layer[0] logical size %d is invalid", logicalSize)
			}
			continue
		}
		if stream.Size() > logicalSize {
			return nil, fmt.Errorf("layer[%d] size %d exceeds top size %d", i, stream.Size(), logicalSize)
		}
	}
	return diffstore.NewStreamReader(sandbox.VMLifecycleContext(ctx), carrier.Layered(streams...), int64(logicalSize)), nil
}

// openEROFSBlockReader exposes only the EROFS prefix of a flattened image or
// parent Sandbox. The optional config ZIP is host metadata and must never be
// visible to a vhost block backend.
func openEROFSBlockReader(ctx context.Context, raw string, opts Options) (diffstore.BlockReader, int64, error) {
	opener := sandbox.FileStreamOpener(func(ctx context.Context, path string, ref manifest.Ref) (fetch.Stream, error) {
		if ref.Scheme == manifest.RefSchemeLive {
			stream, _, err := opts.storage.OpenLive(ctx, ref)
			return stream, err
		}
		opened, err := opts.openFile(ctx, path, ref)
		if err != nil {
			return nil, err
		}
		return opened, nil
	})
	return sandbox.OpenRootImageBlockReaderWithOpener(ctx, raw, opts.Fetcher, opts.RefLocations,
		opts.LocalCodec, opts.LocalRequired, opener)
}

// openDiskRefStream resolves only E's explicit immutable disk graph. A parent
// .sandbox is narrowed to Payload by sandbox.OpenDiskStreamAtWithOpener; its
// runtime config is never adopted recursively.
func openDiskRefStream(ctx context.Context, raw string, opts Options) (fetch.Stream, error) {
	opener := sandbox.FileStreamOpener(func(ctx context.Context, path string, ref manifest.Ref) (fetch.Stream, error) {
		if ref.Scheme == manifest.RefSchemeLive {
			return opts.storage.OpenStreamWithLocations(ctx, path, ref, opts.RefLocations)
		}
		opened, err := opts.openFile(ctx, path, ref)
		if err != nil {
			return nil, err
		}
		return opened, nil
	})
	stream, _, err := sandbox.OpenDiskStreamAtWithOpener(ctx, raw, opts.Fetcher, opts.RefLocations,
		opts.ArtifactRelativeDir, opts.LocalCodec, opts.LocalRequired, opener)
	return stream, err
}

// openMemorySnapshotRef opens one opaque parent S, validates its strict
// logical format, and returns only its memory prefix. Its own from_refs and
// sandbox_ref are deliberately not traversed here; the current S already
// carries the flattened ordered memory chain.
func openMemorySnapshotRef(ctx context.Context, raw string, opts Options) (fetch.Stream, error) {
	ref, err := manifest.ParseRef(raw)
	if err != nil {
		return nil, protectArtifactReadError(opts.LocalCodec, "parse snapshot memory ref", err)
	}
	var stream fetch.Stream
	var directory string
	switch ref.Scheme {
	case manifest.RefSchemeLive:
		stream, opts.storage, err = opts.storage.OpenLive(ctx, ref)
		if err != nil {
			return nil, err
		}
	case manifest.RefSchemeFile:
		relativeDir := ""
		if opts.SnapshotPath != "" {
			relativeDir = filepath.Dir(opts.SnapshotPath)
		}
		path, err := opts.RefLocations.ResolveFile(ref, relativeDir)
		if err != nil {
			return nil, err
		}
		opened, err := opts.openFile(ctx, path, ref)
		if err != nil {
			return nil, err
		}
		stream = opened
		directory = filepath.Dir(opened.ResolvedPath())
	case manifest.RefSchemeManifest:
		stream, _, err = sandbox.OpenManifestStream(ctx, ref.Path, opts.Fetcher)
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unsupported snapshot memory ref scheme %q", ref.Scheme)
	}
	root, err := opts.openSnapshot(ctx, stream, directory)
	if err != nil {
		return nil, err
	}
	parsed, err := snapshot.ParseConfig(root.SnapshotConfig)
	if err != nil {
		_ = root.Close()
		return nil, fmt.Errorf("unsupported snapshot format/version: %w", err)
	}
	canonical, err := snapshot.MarshalConfig(parsed)
	if err != nil || string(canonical) != string(root.SnapshotConfig) {
		_ = root.Close()
		if err != nil {
			return nil, err
		}
		return nil, errors.New("snapshot memory parent snapshot.cfg is not canonically encoded")
	}
	if _, err := executor.Restore(opts.Executor, parsed.EffectiveExecutor()); err != nil {
		return nil, errors.Join(fmt.Errorf("memory parent: %w", err), root.Close())
	}
	if opts.Executor == executor.GVisor {
		if err := validateSentryParent(ctx, root, opts.sentry); err != nil {
			return nil, errors.Join(fmt.Errorf("gvisor memory parent: %w", err), root.Close())
		}
	}
	return root.Memory, nil
}

func openMemoryParentLayers(ctx context.Context, refs []string, opts Options, capacity uint64) (_ []fetch.Stream, retErr error) {
	layers := make([]fetch.Stream, 0, len(refs))
	defer func() {
		if retErr == nil {
			return
		}
		for i := len(layers) - 1; i >= 0; i-- {
			retErr = errors.Join(retErr, layers[i].Close())
		}
	}()
	for i, ref := range refs {
		var stream fetch.Stream
		var err error
		if strings.HasPrefix(ref, "live://") {
			parsed, parseErr := manifest.ParseRef(ref)
			if parseErr != nil {
				return nil, parseErr
			}
			stream, err = opts.storage.DeferLiveLayer(ctx, parsed, capacity, func(ctx context.Context) (fetch.Stream, error) { return openMemorySnapshotRef(ctx, ref, opts) })
		} else {
			stream, err = openMemorySnapshotRef(ctx, ref, opts)
		}
		if err != nil {
			return nil, fmt.Errorf("from_refs[%d]: %w", i, err)
		}
		if stream.Size() != capacity {
			closeErr := stream.Close()
			return nil, errors.Join(
				fmt.Errorf("from_refs[%d] memory size=%d does not match capacity=%d", i, stream.Size(), capacity),
				closeErr,
			)
		}
		layers = append(layers, stream)
	}
	return layers, nil
}

type openedRootSnapshot struct {
	stream        fetch.Stream
	size          int64
	selfRef       string
	bundleRoot    string
	bundleReader  *manifestbundle.Reader
	bundleFetcher *manifestbundle.ManifestFetcher
	opts          Options
}

type openedSandboxSource struct {
	SelectedRef   string // exact physical E chosen by the existing artifact read
	Root          *sandboxfile.Root
	PortableRef   string
	RuntimeRef    string
	RelativeDir   string
	bundleReader  *manifestbundle.Reader
	bundleFetcher *manifestbundle.ManifestFetcher
	bundleSource  *sandbox.BundleSourceBinding
	opts          Options
}

func firstBundleReader(values ...*manifestbundle.Reader) *manifestbundle.Reader {
	for _, value := range values {
		if value != nil {
			return value
		}
	}
	return nil
}

func firstBundleFetcher(values ...*manifestbundle.ManifestFetcher) *manifestbundle.ManifestFetcher {
	for _, value := range values {
		if value != nil {
			return value
		}
	}
	return nil
}

func firstBundleSource(values ...*sandbox.BundleSourceBinding) *sandbox.BundleSourceBinding {
	for _, value := range values {
		if value != nil {
			return value
		}
	}
	return nil
}

// openReferencedSandbox resolves S.snapshot_ref without treating it as a disk
// layer. The strict Sandbox reader exposes portable C0 and optional image
// config; later disk opens consume only its Payload through openDiskRefStream.
func openReferencedSandbox(ctx context.Context, raw string, opts Options) (*openedSandboxSource, error) {
	ref, err := manifest.ParseRef(raw)
	if err != nil {
		return nil, err
	}
	source := &openedSandboxSource{PortableRef: ref.String(), RuntimeRef: ref.String(), SelectedRef: ref.String(), opts: opts}
	var stream fetch.Stream
	switch ref.Scheme {
	case manifest.RefSchemeLive:
		stream, source.opts.storage, err = opts.storage.OpenLive(ctx, ref)
		if err != nil {
			return nil, err
		}
		source.PortableRef, err = source.opts.storage.ScopeLiveRef(ref.String())
		if err != nil {
			stream.Close()
			return nil, err
		}
		source.RuntimeRef, source.SelectedRef = source.PortableRef, source.PortableRef
	case manifest.RefSchemeManifest:
		if scoped, ok := opts.Fetcher.(*manifestbundle.ManifestFetcher); ok {
			key, parseErr := manifest.ParseKeyRef(ref.Path)
			if parseErr != nil {
				return nil, parseErr
			}
			var selected manifestbundle.ManifestSource
			selectErr := readretry.Do(ctx, func() error {
				var err error
				selected, err = scoped.SelectManifest(ctx, key)
				return err
			})
			if selectErr != nil {
				return nil, selectErr
			}
			if selected.Reader != nil {
				carrier := selected.Ref
				if carrier == "" {
					carrier = opts.SnapshotRef
					if carrier == "" {
						carrier = "file://" + opts.SnapshotPath
					}
				}
				parseCarrier := manifest.ParseBaseRef
				if selected.Ref == "" && opts.SnapshotRef != "" {
					parseCarrier = manifest.ParseRef
				}
				physical, parseErr := parseCarrier(carrier)
				if parseErr != nil {
					return nil, parseErr
				}
				if physical.Location == "" {
					if selected.Ref == "" {
						physical.Path = opts.SnapshotPath
					} else if !filepath.IsAbs(physical.Path) {
						physical.Path = filepath.Join(filepath.Dir(opts.SnapshotPath), physical.Path)
					}
				}
				physical = physical.Base()
				physical.DigestScheme, physical.Digest = "manifest", ref.Path
				source.SelectedRef = physical.String()
				path, resolveErr := opts.RefLocations.ResolveFile(physical, filepath.Dir(opts.SnapshotPath))
				if resolveErr != nil {
					return nil, resolveErr
				}
				path, resolveErr = filepath.Abs(path)
				if resolveErr != nil {
					return nil, resolveErr
				}
				path, resolveErr = filepath.EvalSymlinks(path)
				if resolveErr != nil {
					return nil, resolveErr
				}
				source.RelativeDir = filepath.Dir(path)
			}
			stream, err = readretry.Open(ctx, func() (fetch.Stream, error) {
				return selected.OpenManifest(ctx, key)
			})
		} else {
			stream, _, err = sandbox.OpenManifestStream(ctx, ref.Path, opts.Fetcher)
		}
		if err != nil {
			return nil, err
		}
	case manifest.RefSchemeFile:
		relativeDir := ""
		if opts.SnapshotPath != "" {
			relativeDir = filepath.Dir(opts.SnapshotPath)
		}
		path, err := opts.RefLocations.ResolveFile(ref, relativeDir)
		if err != nil {
			return nil, err
		}
		if !filepath.IsAbs(path) {
			path, err = filepath.Abs(path)
			if err != nil {
				return nil, err
			}
		}
		path, err = filepath.EvalSymlinks(path)
		if err != nil {
			return nil, err
		}
		opened, err := opts.openFile(ctx, path, ref)
		if err != nil {
			return nil, err
		}
		stream = opened
		source.RelativeDir = filepath.Dir(path)
		resolved := ref
		if resolved.Location == "" {
			resolved.Path = path
		}
		portable := ref
		if key, bundle := opened.RootManifestKey(); bundle {
			resolved.DigestScheme, resolved.Digest = "manifest", manifest.HexKey(key)
			portable.Path = filepath.Base(path)
			portable.DigestScheme, portable.Digest = "manifest", manifest.HexKey(key)
			source.opts = opts.withBundleFetcher(opened.ScopedFetcher())
			source.bundleReader = opened.BundleReader()
			source.bundleFetcher = opened.ManifestFetcher()
			physicalRef, physicalPath, sourceErr := fileBundleSource(path, ref.String())
			if sourceErr != nil {
				_ = opened.Close()
				return nil, sourceErr
			}
			source.bundleSource = &sandbox.BundleSourceBinding{
				RootRef: physicalRef, RootPath: physicalPath, Refs: opened.BundleReader().Refs(),
				Reader: opened.BundleReader(), Fetcher: opened.ManifestFetcher(),
			}
		} else {
			scheme, digest := opened.Digest()
			if scheme == "" || digest == "" {
				_ = opened.Close()
				return nil, errors.New("local Sandbox has no declared content identity")
			}
			resolved.DigestScheme, resolved.Digest = scheme, digest
			portable.Path = digest + ".sandbox"
			portable.DigestScheme, portable.Digest = scheme, digest
		}
		source.PortableRef = portable.String()
		source.RuntimeRef = resolved.String()
		source.SelectedRef = resolved.String()
	default:
		return nil, fmt.Errorf("unsupported Sandbox source scheme %q", ref.Scheme)
	}
	root, err := sandboxfile.Open(ctx, stream)
	if err != nil {
		return nil, err
	}
	source.Root = root
	if opened, ok := stream.(*artifact.OpenedFile); ok && artifact.HasLiveGraph(root.Portable) {
		scoped, closer, err := source.opts.storage.OpenCheckpointLiveAccess(ctx, source.RelativeDir)
		if err != nil {
			root.Close()
			return nil, err
		}
		opened.RetainLiveAccess(closer)
		source.opts.storage = scoped
	}
	root.Portable, err = source.opts.storage.ScopeLiveGraph(root.Portable)
	if err != nil {
		root.Close()
		return nil, err
	}
	return source, nil
}

func preflightRestoreDiskGraph(ctx context.Context, cfg *config.SandboxConfig, opts Options, relativeDir string, diffCustomerKey [32]byte) error {
	if cfg == nil {
		return errors.New("nil restored Sandbox config")
	}
	opts.ArtifactRelativeDir = relativeDir
	seen := make(map[string]uint64)
	seenImages := make(map[string]uint64)
	open := func(field, raw string, expected ...uint64) (uint64, error) {
		if raw == "" {
			return 0, fmt.Errorf("%s is empty", field)
		}
		if size, ok := seen[raw]; ok {
			return size, nil
		}
		layerCtx := ctx
		deferred := len(expected) != 0 && strings.HasPrefix(raw, "live://")
		if deferred {
			layerCtx = artifact.WithDeferredLiveDisk(ctx, int64(expected[0]))
		}
		stream, err := openDiskRefStream(layerCtx, raw, opts)
		if err != nil {
			return 0, fmt.Errorf("%s: %w", field, err)
		}
		size := stream.Size()
		if closeErr := stream.Close(); closeErr != nil {
			return 0, fmt.Errorf("%s close: %w", field, closeErr)
		}
		if !deferred {
			seen[raw] = size
		}
		return size, nil
	}
	openImage := func(field, raw string) (uint64, error) {
		if raw == "" {
			return 0, fmt.Errorf("%s is empty", field)
		}
		if size, ok := seenImages[raw]; ok {
			return size, nil
		}
		reader, size, err := openEROFSBlockReader(ctx, raw, opts)
		if err != nil {
			return 0, fmt.Errorf("%s: %w", field, err)
		}
		if closeErr := reader.Close(); closeErr != nil {
			return 0, fmt.Errorf("%s close: %w", field, closeErr)
		}
		seenImages[raw] = uint64(size)
		return uint64(size), nil
	}
	checkLayers := func(field, top string, lowers []string) error {
		if top == "" && len(lowers) == 0 && opts.checkpointPlan != nil && len(opts.checkpointReopen) != 0 {
			return nil
		}
		want, err := open(field, top)
		if err != nil {
			return err
		}
		for i, raw := range lowers {
			size, err := open(fmt.Sprintf("%s.base_from_refs[%d]", field, i), raw, want)
			if err != nil {
				return err
			}
			if size > want {
				return fmt.Errorf("%s layer size %d exceeds top size %d", field, size, want)
			}
		}
		return nil
	}
	openLayers := func(field, top string, lowers []string) (diffstore.BlockReader, error) {
		if top == "" && len(lowers) == 0 && opts.checkpointPlan != nil && len(opts.checkpointReopen) != 0 {
			return nil, nil
		}
		refs := append([]string{top}, lowers...)
		streams := make([]fetch.Stream, 0, len(refs))
		var logicalSize uint64
		fail := func(cause error) (diffstore.BlockReader, error) {
			for _, stream := range streams {
				cause = errors.Join(cause, stream.Close())
			}
			return nil, cause
		}
		for i, raw := range refs {
			layerCtx := ctx
			if i > 0 && strings.HasPrefix(raw, "live://") {
				layerCtx = artifact.WithDeferredLiveDisk(ctx, int64(logicalSize))
			}
			stream, err := openDiskRefStream(layerCtx, raw, opts)
			if err != nil {
				return fail(fmt.Errorf("%s layer[%d]: %w", field, i, err))
			}
			if i == 0 {
				logicalSize = stream.Size()
				if logicalSize > math.MaxInt64 {
					streams = append(streams, stream)
					return fail(fmt.Errorf("%s logical size %d exceeds host block-reader limit", field, logicalSize))
				}
			} else if stream.Size() > logicalSize {
				streams = append(streams, stream)
				return fail(fmt.Errorf("%s layer[%d] size %d exceeds top size %d", field, i, stream.Size(), logicalSize))
			}
			streams = append(streams, stream)
		}
		layered := carrier.Layered(streams...)
		return diffstore.NewStreamReader(sandbox.VMLifecycleContext(ctx), layered, int64(logicalSize)), nil
	}
	validateWritable := func(field string, root *config.RootConfig, diskKey string, pure bool) (retErr error) {
		top, lowers := root.Base, root.BaseFromRefs
		diffURI := root.Diff
		if root.Overlay != nil {
			top, lowers = root.Overlay.Base, root.Overlay.BaseFromRefs
			diffURI = root.Overlay.Diff
		}
		var base diffstore.BlockReader
		var err error
		if pure && top != "" {
			source := config.DiskV1{Kind: "disk", Version: 1, Base: top, BaseFromRefs: lowers}
			base, _, _, err = sandbox.OpenDiskV1Source(ctx, source, opts.storage, opts.RefLocations)
		} else {
			base, err = openLayers(field, top, lowers)
		}
		if err != nil {
			return err
		}
		if base != nil {
			defer func() { retErr = errors.Join(retErr, base.Close()) }()
		}
		if diffURI == "" {
			diffURI = sandbox.DefaultDiskDiffURI(
				sandbox.DefaultBaseDir(opts.BaseRoot, opts.PathID), opts.SandboxID, diskKey)
		}
		scheme, diffPath, ok := config.SchemeAndPath(diffURI)
		if !ok || scheme != "file" {
			return fmt.Errorf("%s writable diff invalid URI: %s", field, diffURI)
		}
		if opts.checkpointPlan.Following() != nil {
			for _, b := range opts.checkpointPlan.Disks {
				if b.Path == diffPath {
					return b.ValidateFilesystem(ctx, base)
				}
			}
			return errors.New("restore preflight disk absent from following plan")
		}
		var cowOptions []diffstore.DiskOption
		if opts.checkpointPlan != nil {
			found := false
			for _, binding := range opts.checkpointPlan.Disks {
				if binding.Path == diffPath {
					if !opts.checkpointPlan.Ordinary {
						cowOptions = append(cowOptions, diffstore.WithCheckpoint(binding.DiffID, binding.BaseID))
					}
					found = true
					break
				}
			}
			if !found {
				return errors.New("restore preflight disk absent from checkpoint plan")
			}
		}
		if opts.LocalCodec != nil {
			cowOptions = append(cowOptions, diffstore.WithDiffEncryption(diffCustomerKey, opts.LocalRequired))
		}
		info, statErr := os.Stat(diffPath)
		switch {
		case statErr == nil:
			if info.Size() == 0 {
				return fmt.Errorf("%s writable diff %s is empty; provide a formatted ext4 diff", field, diffPath)
			}
			if err := diffstore.ValidateExistingDiffExt4(ctx, diffPath, base, cowOptions...); err != nil {
				return fmt.Errorf("%s writable diff: %w", field, err)
			}
		case !os.IsNotExist(statErr):
			return fmt.Errorf("%s writable diff stat: %w", field, statErr)
		default:
			if err := validateRestoreExt4Reader(ctx, base); err != nil {
				return fmt.Errorf("%s immutable ext4 layers: %w", field, err)
			}
		}
		return nil
	}
	checkRoot := func(field string, root *config.RootConfig) error {
		if root.Overlay == nil {
			return checkLayers(field, root.Base, root.BaseFromRefs)
		}
		if _, err := openImage(field+".base", root.Base); err != nil {
			return err
		}
		return checkLayers(field+".overlay", root.Overlay.Base, root.Overlay.BaseFromRefs)
	}
	if err := checkRoot("boot.root", &cfg.Boot.Root); err != nil {
		return err
	}
	if err := validateWritable("boot.root", &cfg.Boot.Root, "overlay", false); err != nil {
		return err
	}
	for i := range cfg.Boot.Disks {
		disk := &cfg.Boot.Disks[i]
		if disk.Unbound() {
			continue
		}
		if !disk.PureBlock {
			if err := checkRoot(fmt.Sprintf("boot.disks[%d]", i), &disk.RootConfig); err != nil {
				return err
			}
		}
		if err := validateWritable(fmt.Sprintf("boot.disks[%d]", i), &cfg.Boot.Disks[i].RootConfig, fmt.Sprintf("disk%d", i), disk.PureBlock); err != nil {
			return err
		}
	}
	return nil
}

func validateRestoreExt4Reader(ctx context.Context, reader diffstore.BlockReader) error {
	if diskpolicy.Opaque(ctx) {
		if reader == nil {
			return errors.New("missing writable source")
		}
		return diffstore.ValidateWritableSize(reader.Size())
	}
	const magicOffset = int64(1024 + 0x38)
	if err := ctx.Err(); err != nil {
		return err
	}
	if reader.Size() < magicOffset+2 {
		return errors.New("effective writable disk is too small for an ext4 superblock")
	}
	var magic [2]byte
	n, err := reader.ReadAt(magic[:], magicOffset)
	if err != nil && (readretry.IsTerminal(err) || readerr.IsPermanent(err) || !(errors.Is(err, io.EOF) && n == len(magic))) {
		return fmt.Errorf("read ext4 superblock magic: %w", err)
	}
	if n != len(magic) {
		return io.ErrUnexpectedEOF
	}
	if magic != [2]byte{0x53, 0xef} {
		return errors.New("effective writable disk is not a formatted ext4 filesystem")
	}
	return ctx.Err()
}

// openRootSnapshot opens a root once before restore side effects. A local
// Manifest Bundle installs its Manifest-level scoped Fetcher into the returned
// Options and remains open for the complete sandbox lifetime.
func openRootSnapshot(ctx context.Context, opts Options) (*openedRootSnapshot, error) {
	if strings.HasPrefix(opts.SnapshotRef, "live://") {
		if opts.SnapshotPath != "" || opts.SnapshotManifestKey != "" {
			return nil, errors.New("Live snapshot ref cannot be combined with a file or manifest root")
		}
		ref, err := manifest.ParseRef(opts.SnapshotRef)
		if err != nil {
			return nil, err
		}
		stream, scoped, err := opts.storage.OpenLive(ctx, ref)
		if err != nil {
			return nil, err
		}
		if stream.Size() > math.MaxInt64 {
			stream.Close()
			return nil, errors.New("Live snapshot is too large")
		}
		opts.storage = scoped
		self, err := scoped.ScopeLiveRef(ref.String())
		if err != nil {
			stream.Close()
			return nil, err
		}
		return &openedRootSnapshot{stream: stream, size: int64(stream.Size()), selfRef: self, opts: opts}, nil
	}
	if opts.SnapshotPath != "" {
		ref := manifest.Ref{Scheme: manifest.RefSchemeFile, Path: opts.SnapshotPath}
		if opts.SnapshotRef != "" {
			parsed, err := manifest.ParseRef(opts.SnapshotRef)
			if err != nil {
				return nil, protectArtifactReadError(opts.LocalCodec, "parse snapshot ref", err)
			}
			if parsed.Scheme != manifest.RefSchemeFile {
				return nil, fmt.Errorf("snapshot path cannot use %s ref", parsed.Scheme)
			}
			if parsed.Location != "" {
				resolved, err := opts.RefLocations.ResolveFile(parsed, "")
				if err != nil {
					return nil, err
				}
				if filepath.Clean(resolved) != filepath.Clean(opts.SnapshotPath) {
					return nil, fmt.Errorf("located root ref does not resolve to snapshot path")
				}
			}
			ref = parsed
		}
		opened, err := opts.openFile(ctx, opts.SnapshotPath, ref)
		if err != nil {
			return nil, protectArtifactReadError(opts.LocalCodec, "open local snapshot", err)
		}
		if opened.Size() > math.MaxInt64 {
			_ = opened.Close()
			return nil, fmt.Errorf("snapshot is too large")
		}
		root := &openedRootSnapshot{stream: opened, size: int64(opened.Size()), opts: opts}
		if opts.storage != nil {
			scoped, closer, err := opts.storage.OpenCheckpointLiveAccess(ctx, filepath.Dir(opened.ResolvedPath()))
			if err != nil {
				opened.Close()
				return nil, err
			}
			opened.RetainLiveAccess(closer)
			opts.storage = scoped
			root.opts = opts
		}
		if key, ok := opened.RootManifestKey(); ok {
			root.bundleRoot = manifest.HexKey(key)
			root.opts = opts.withBundleFetcher(opened.ScopedFetcher())
			root.bundleReader = opened.BundleReader()
			root.bundleFetcher = opened.ManifestFetcher()
			root.selfRef, err = fileBundleRef(opts.SnapshotPath, opts.SnapshotRef, key)
		} else {
			scheme, digest := opened.Digest()
			root.selfRef, err = fileSnapshotRef(opts.SnapshotPath, opts.SnapshotRef, scheme, digest, opts.LocalCodec)
		}
		if err != nil {
			_ = opened.Close()
			return nil, fmt.Errorf("snapshot self ref: %w", err)
		}
		return root, nil
	}

	stream, size, err := sandbox.OpenManifestStream(ctx, opts.SnapshotManifestKey, opts.Fetcher)
	if err != nil {
		return nil, fmt.Errorf("open manifest snapshot: %w", err)
	}
	selfRef := opts.SnapshotRef
	if selfRef == "" {
		selfRef = "manifest://" + opts.SnapshotManifestKey
	}
	return &openedRootSnapshot{stream: stream, size: size, selfRef: selfRef, opts: opts}, nil
}

func fileBundleRef(path, rawRef string, key store.ContentKey) (string, error) {
	source, _, err := fileBundleSource(path, rawRef)
	if err != nil {
		return "", err
	}
	ref, err := manifest.ParseBaseRef(source)
	if err != nil {
		return "", err
	}
	ref.DigestScheme = "manifest"
	ref.Digest = manifest.HexKey(key)
	if rawRef != "" {
		original, err := manifest.ParseRef(rawRef)
		if err != nil {
			return "", err
		}
		ref.Runtime = original.Runtime
	}
	if err := ref.Validate(); err != nil {
		return "", err
	}
	return ref.String(), nil
}

func fileBundleSource(path, rawRef string) (string, string, error) {
	ref := manifest.Ref{Scheme: manifest.RefSchemeFile}
	if rawRef != "" {
		parsed, err := manifest.ParseRef(rawRef)
		if err != nil {
			return "", "", err
		}
		if parsed.Scheme != manifest.RefSchemeFile {
			return "", "", fmt.Errorf("Bundle source must use file://")
		}
		ref = parsed
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return "", "", err
	}
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", "", err
	}
	real, err = filepath.Abs(real)
	if err != nil {
		return "", "", err
	}
	if ref.Location != "" {
		// A located alias is portable only when its final target is a
		// canonical sibling in the same location directory. Otherwise the
		// basename recorded in bundle/refs would resolve to a different file.
		locationDir, err := filepath.EvalSymlinks(filepath.Dir(path))
		if err != nil {
			return "", "", err
		}
		if filepath.Clean(locationDir) != filepath.Clean(filepath.Dir(real)) {
			return "", "", fmt.Errorf("located Bundle alias target must remain in the same location directory")
		}
	}
	ref.Path = filepath.Base(real)
	ref = ref.Base()
	ref.DigestScheme = ""
	ref.Digest = ""
	if err := ref.Validate(); err != nil {
		return "", "", err
	}
	if _, err := manifestbundle.EncodeRefs([]string{ref.String()}); err != nil {
		return "", "", fmt.Errorf("canonical Bundle source: %w", err)
	}
	return ref.String(), real, nil
}

// fileSnapshotRef returns the content-addressed ref for a file-mode snapshot
// bundle. It follows a node-local <sid>.snapshot symlink, then records the
// actual external scheme and digest in the child snapshot's from_refs.
func fileSnapshotRef(path, rawRef, scheme, digest string, codec tarstream.Codec) (string, error) {
	var ref manifest.Ref
	if rawRef != "" {
		parsed, err := manifest.ParseRef(rawRef)
		if err != nil {
			return "", protectArtifactReadError(codec, "parse snapshot ref", err)
		}
		ref = parsed
	} else {
		ref = manifest.Ref{Scheme: manifest.RefSchemeFile}
	}
	real := path
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		real = resolved
	}
	if ref.Location == "" {
		ref.Path = filepath.Base(real)
	}
	ref.DigestScheme = scheme
	ref.Digest = digest
	if err := ref.Validate(); err != nil {
		return "", err
	}
	return ref.String(), nil
}
