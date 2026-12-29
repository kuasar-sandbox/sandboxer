package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/ingest"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/internal/diskpolicy"
	"github.com/kuasar-sandbox/sandboxer/internal/executor"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/readiness"
	runtimesdk "github.com/kuasar-sandbox/sandboxer/pkg/runtime"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandbox"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/stdio"
	"github.com/kuasar-sandbox/sandboxer/pkg/util"
)

// runCmd implements `sandbox-ctl run`. With --restore=<ref> it switches
// to restore mode (snapshot bundle); without it goes cold-start.
//
// stdio model: see docs/runtime.md#run. The app's stdin/stdout/stderr
// (pipe mode) or a single pty (--tty) travel over the vsock stdio MUX.
// --tty defaults to auto-detect (on iff stdin and stdout are both
// terminals); pipe-mode --stdin/--stdout/--stderr and their -from/-to
// variants force pipe mode. The guest kernel dmesg is a separate channel
// — --console off|default|file=PATH (default: our stderr).
//
// --ch-binary defaults to a precedence chain: SANDBOX_CH_PATH env →
// directory of running sandbox-ctl executable → exec.LookPath.
//
// --run-root defaults to SANDBOX_RUN_ROOT env or "/run/sandbox" (tmpfs:
// sockets + snap staging). --base-root defaults to SANDBOX_BASE_ROOT env or
// "/var/lib/sandbox" (on-disk: the overlay diff).
func runCmd(args []string) int {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)

	requested := fs.String("executor", executor.Auto, "execution backend: auto (prefer KVM on cold boot, follow snapshot on restore), kvm or gvisor")
	enableCheckpoint := fs.Bool("enable-checkpoint", false, "retain versioned writable disks in BaseRoot/PathID/checkpoint")
	checkpointMode := fs.String("checkpoint-mode", "", "deprecated: local|bundle only for automatic Live reception and BindDisk. New checkpoints use local (requires --enable-checkpoint)")
	prestarted := fs.Bool("live-prestarted", false, "use a prestarted checkpoint receiver for a deferred Live slot bind")
	var liveInputs liveInputFlags
	fs.Var(&liveInputs, "live-from", "Live source [name=]uds:/path|tcp:host:port|fd:N (repeatable; requires --enable-checkpoint)")
	retainInstance := fs.String("retain-instance", "", "parent object instance owning the current disks (requires --run-id)")
	currentRunID := fs.String("run-id", "", "exact execution identity (generated when omitted)")
	configPath := fs.String("config", "", "sandbox.yaml path(s), ':'-separated, merged front-to-back (or SANDBOX_CONFIG env)")
	manifestPath := fs.String("manifest-config", "", "path to storage config YAML (overrides MANIFEST_CONFIG env; controls Manifest access and local/ref encryption policies)")
	sandboxID := fs.String("sandbox-id", "", "sandbox id (overrides sandbox.yaml)")
	pathID := fs.String("path-id", "", "run-root/base-root directory leaf (default: sandbox-id)")
	chBinary := fs.String("ch-binary", "", "path to cloud-hypervisor binary (default: SANDBOX_CH_PATH env, exe-dir, or PATH)")
	runRoot := fs.String("run-root", "", "tmpfs run root: sockets + snap staging (overrides SANDBOX_RUN_ROOT env; default /run/sandbox)")
	baseRoot := fs.String("base-root", "", "on-disk base root: overlay diff (overrides SANDBOX_BASE_ROOT env; default /var/lib/sandbox)")
	refLocations := config.RefLocations{}
	fs.Var(refLocations, "ref-location", "trusted ref location name=file:///absolute/path (repeatable)")

	cgroupPath := fs.String("cgroup-path", "", "existing cgroup v2 target: absolute path or inherited fd=N; empty = no cgroup")
	statsJSON := fs.String("stats-json", "", "if set, write per-backend + uffd stats as JSON to this path on shutdown")
	reconfigureNetwork := fs.Bool("sentry-reconfigure-network", false, "with --restore, allow a compatible IPv4, gateway or MTU change on the same gVisor NIC")
	networkFD := fs.Int("sentry-network-fd", -1, "wait for port activation over an inherited Unix stream socket before Sentry guest launch or restore")
	readyFD := fs.Int("ready-fd", -1, "write control_ready and ready events to an inherited fd")

	fromRef := fs.String("from", "", "Sandbox artifact reference — cold-start its portable workload and root payload")
	restoreRef := fs.String("restore", "", "Snapshot reference — restore memory and VMM execution state")
	replaceBoot := fs.Bool("replace-boot", false, "with --from, replace the complete boot definition from host config")

	// stdio flags. The bool flags (--stdin/--stdout/--stderr/--tty) are
	// tri-state — "not set" must be distinguishable from "set to false"
	// — so we read fs.Visit after Parse to wrap them in *bool.
	stdinFlag := fs.Bool("stdin", false, "pipe mode: connect app stdin to sandbox-ctl's stdin (default off → /dev/null)")
	stdoutFlag := fs.Bool("stdout", true, "pipe mode: app stdout → sandbox-ctl stdout (default on; --stdout=false discards)")
	stderrFlag := fs.Bool("stderr", true, "pipe mode: app stderr → sandbox-ctl stderr (default on; --stderr=false discards)")
	stdinFrom := fs.String("stdin-from", "", "pipe mode: app stdin reads from FILE (implies --stdin)")
	stdoutTo := fs.String("stdout-to", "", "pipe mode: app stdout → FILE or journald=TAG[,FIELD=VALUE...] (implies --stdout)")
	stderrTo := fs.String("stderr-to", "", "pipe mode: app stderr → FILE or journald=TAG[,FIELD=VALUE...] (implies --stderr)")
	ttyFlag := fs.Bool("tty", false, "give the app a pty + put our terminal in raw mode (default: auto = on iff stdin&stdout are terminals; mutually exclusive with --stdin/--stdout/--stderr/--*-from/--*-to)")
	console := fs.String("console", "default", "guest kernel dmesg sink: off | default (our stderr) | file=PATH | journald=TAG[,FIELD=VALUE...]")

	logTo := fs.String("log-to", "default", "component diagnostics: default (stderr) | journald=TAG[,FIELD=VALUE...]")

	// Reliability backstop: after N consecutive failed pings, sandbox-ctl
	// SIGTERMs CH so cmd.Wait returns rather than hanging on a wedged-
	// but-alive guest. 0 = disabled (default — wait for the user's signal).
	// With the default 1 s ping interval, 30 ≈ 30 s of unreachability.
	pingFatal := fs.Int("ping-fatal-threshold", 0,
		"consecutive ping failures before SIGTERMing CH (overrides SANDBOX_PING_FATAL_THRESHOLD env; 0 disables)")

	// Periodic lazy-load stats: every interval, log uffd page-in + vhost read
	// rates, in-flight/queue gauges, and fetch latency so a slow remote/cache
	// is visible in real time. Idle intervals are skipped (quiet once warm).
	statsInterval := fs.Duration("stats-interval", 30*time.Second,
		"periodic lazy-load stats log interval (overrides SANDBOX_STATS_INTERVAL env; 0 disables)")

	// --connect LOCAL:TARGET (guest dials) or LOCAL::TARGET (guest accepts)
	// — port-forward a host-local endpoint to a guest-side endpoint
	// (repeatable). LOCAL is a UDS path or fd=N (an inherited, already-
	// listening socket); TARGET is host:port (tcp) or an absolute/abstract
	// path (unix, when it starts with '/' or '@').
	var forwards forwardFlags
	fs.Var(&forwards, "connect",
		"port-forward LOCAL:TARGET (guest dials) or LOCAL::TARGET (guest accepts); "+
			"LOCAL = UDS path or fd=N; TARGET = host:port or /path|@abstract (repeatable)")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	switch *requested {
	case executor.Auto, executor.KVM, executor.GVisor:
	default:
		fmt.Fprintf(os.Stderr, "sandbox-ctl run: invalid --executor %q (want auto, kvm or gvisor)\n", *requested)
		return 2
	}
	checkpointModeSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "checkpoint-mode" {
			checkpointModeSet = true
		}
	})
	if checkpointModeSet && (!*enableCheckpoint || *checkpointMode == "") {
		fmt.Fprintln(os.Stderr, "sandbox-ctl run: explicit --checkpoint-mode requires --enable-checkpoint and local or bundle")
		return 2
	}
	mode, err := sandbox.NormalizeCheckpointMode(*enableCheckpoint, *checkpointMode)
	if err != nil {
		fmt.Fprintf(os.Stderr, "sandbox-ctl run: %v\n", err)
		return 2
	}
	if *prestarted && (!*enableCheckpoint || *sandboxID == "" || len(liveInputs) != 0) {
		fmt.Fprintln(os.Stderr, "sandbox-ctl run: --live-prestarted requires --enable-checkpoint, --sandbox-id and no --live-from")
		return 2
	}
	if len(liveInputs) > 0 && !*enableCheckpoint {
		fmt.Fprintln(os.Stderr, "sandbox-ctl run: --live-from requires --enable-checkpoint")
		return 2
	}
	diagnostics, closeLog, err := componentLog(*logTo)
	if err != nil {
		fmt.Fprintf(os.Stderr, "sandbox-ctl run: --log-to: %v\n", err)
		return 2
	}
	// Registered first so lifecycle cleanup and terminal errors finish before
	// the component writer is flushed and the previous logger is restored.
	defer closeLog()
	if fs.NArg() != 0 {
		fmt.Fprintln(diagnostics, "sandbox-ctl run: unexpected positional arguments")
		return 2
	}
	if *reconfigureNetwork && (*restoreRef == "" || *requested == executor.KVM) {
		fmt.Fprintln(diagnostics, "sandbox-ctl run: --sentry-reconfigure-network requires --restore with gvisor or auto")
		return 2
	}
	if *fromRef != "" && *restoreRef != "" {
		fmt.Fprintln(diagnostics, "sandbox-ctl run: --from and --restore are mutually exclusive")
		return 2
	}
	if *replaceBoot && *restoreRef != "" {
		fmt.Fprintln(diagnostics, "sandbox-ctl run: --replace-boot is not valid with --restore")
		return 2
	}
	if *replaceBoot && *fromRef == "" {
		fmt.Fprintln(diagnostics, "sandbox-ctl run: --replace-boot requires --from")
		return 2
	}
	if *configPath == "" {
		*configPath = os.Getenv("SANDBOX_CONFIG")
	}
	if *replaceBoot && *configPath == "" {
		fmt.Fprintln(diagnostics, "sandbox-ctl run: --replace-boot requires --config or SANDBOX_CONFIG")
		return 2
	}
	if *sandboxID != "" {
		if err := validateSandboxIDArg(*sandboxID); err != nil {
			fmt.Fprintf(diagnostics, "sandbox-ctl run: --sandbox-id: %v\n", err)
			return 2
		}
	}
	if *pathID != "" {
		if err := validatePathIDArg(*pathID); err != nil {
			fmt.Fprintf(diagnostics, "sandbox-ctl run: --path-id: %v\n", err)
			return 2
		}
	}
	readyFDSet, networkFDSet := false, false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "sentry-network-fd" {
			networkFDSet = true
		}
		if f.Name == "ready-fd" {
			readyFDSet = true
		}
	})
	var onNetworkReady func(context.Context) error
	if networkFDSet {
		if readyFDSet && *readyFD == *networkFD {
			fmt.Fprintln(diagnostics, "sandbox-ctl run: --ready-fd and --sentry-network-fd must be distinct")
			return 2
		}
		port, err := newSentryPort(*networkFD)
		if err != nil {
			fmt.Fprintf(diagnostics, "sandbox-ctl run: --sentry-network-fd: %v\n", err)
			return 2
		}
		defer port.Close()
		onNetworkReady = port.activate
	}
	var readyWriter *readiness.Writer
	if readyFDSet {
		var err error
		readyWriter, err = newReadinessFDWriter(*readyFD, func(format string, args ...any) {
			log.Printf("[sandbox-ctl] "+format, args...)
		})
		if err != nil {
			fmt.Fprintf(diagnostics, "sandbox-ctl run: %v\n", err)
			return 2
		}
		// Every subsequent return closes the descriptor, so startup failure is
		// represented by EOF (possibly after control_ready).
		defer readyWriter.Close()
	}
	var notifyReadiness sandbox.ReadinessNotify
	if readyWriter != nil {
		notifyReadiness = readyWriter.Notify
	}
	// --ping-fatal-threshold precedence: flag > env > 0 (disabled).
	pingFatalSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "ping-fatal-threshold" {
			pingFatalSet = true
		}
	})
	if !pingFatalSet {
		if s := os.Getenv("SANDBOX_PING_FATAL_THRESHOLD"); s != "" {
			n, err := strconv.Atoi(s)
			if err != nil || n < 0 {
				fmt.Fprintf(diagnostics, "sandbox-ctl run: bad SANDBOX_PING_FATAL_THRESHOLD=%q (want non-negative int)\n", s)
				return 2
			}
			*pingFatal = n
		}
	}

	// --stats-interval precedence: flag > SANDBOX_STATS_INTERVAL env > 30s default.
	statsIntervalSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "stats-interval" {
			statsIntervalSet = true
		}
	})
	if !statsIntervalSet {
		if s := os.Getenv("SANDBOX_STATS_INTERVAL"); s != "" {
			d, err := time.ParseDuration(s)
			if err != nil || d < 0 {
				fmt.Fprintf(diagnostics, "sandbox-ctl run: bad SANDBOX_STATS_INTERVAL=%q (want non-negative duration)\n", s)
				return 2
			}
			*statsInterval = d
		}
	}

	// Detect which tri-state bool flags were explicitly set.
	var stdinSet, stdoutSet, stderrSet, ttySet bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "stdin":
			stdinSet = true
		case "stdout":
			stdoutSet = true
		case "stderr":
			stderrSet = true
		case "tty":
			ttySet = true
		}
	})
	tri := func(set bool, v *bool) *bool {
		if !set {
			return nil
		}
		x := *v
		return &x
	}
	stdioMode, err := stdio.FromFlags(
		tri(stdinSet, stdinFlag), tri(stdoutSet, stdoutFlag), tri(stderrSet, stderrFlag),
		*stdinFrom, *stdoutTo, *stderrTo, tri(ttySet, ttyFlag), *console)
	if err != nil {
		fmt.Fprintf(diagnostics, "sandbox-ctl run: %v\n", err)
		return 2
	}

	// Resolve --run-root / --base-root (flag > env > default) first — the
	// config-socket pidfile lives under run-root.
	if stdioMode.TTY {
		winch := make(chan os.Signal, 1)
		signal.Notify(winch, syscall.SIGWINCH)
		defer signal.Stop(winch)
		stdioMode.WindowChanges = winch
	}

	rd := *runRoot
	if rd == "" {
		rd = os.Getenv("SANDBOX_RUN_ROOT")
	}
	if rd == "" {
		rd = "/run/sandbox"
	}
	br := *baseRoot
	if br == "" {
		br = os.Getenv("SANDBOX_BASE_ROOT")
	}
	if br == "" {
		br = "/var/lib/sandbox"
	}

	chBin := *chBinary
	selected := *requested
	if *restoreRef == "" {
		selected, err = executor.Cold(*requested)
		if err != nil {
			fmt.Fprintln(diagnostics, err)
			return 1
		}
		if selected == executor.KVM && chBin == "" {
			chBin, err = locateCH()
			if err != nil {
				fmt.Fprintf(diagnostics, "sandbox-ctl run: cloud-hypervisor not found: %v\n", err)
				return 1
			}
		}
	}

	// Load the sandbox + manifest config from --config / --manifest-config (files
	// + env). The orchestrator delivers per-sandbox config by writing these files;
	// the secret manifest key rides in the MANIFEST_KEY env (resolved by
	// pkg/manifest). orchestrator-ctl run-task sets both up before exec'ing here.
	if *configPath == "" && *fromRef == "" {
		fmt.Fprintln(diagnostics, "sandbox-ctl run: --config or SANDBOX_CONFIG required")
		return 2
	}
	cfg, presence, err := loadRunConfig(*configPath, *fromRef != "" || *restoreRef != "")
	if err != nil {
		fmt.Fprintln(diagnostics, err)
		return 1
	}
	if selected == executor.GVisor && *restoreRef == "" {
		if err := cfg.Resources.DiffCOW.ValidateSentryDiscard(); err != nil {
			fmt.Fprintln(diagnostics, err)
			return 1
		}
	}
	manifestCfg, err := config.LoadManifestConfig(*manifestPath)
	if err != nil {
		if !errors.Is(err, manifest.ErrConfigNotProvided) {
			fmt.Fprintf(diagnostics, "[sandbox-ctl] manifest config: %v\n", err)
			return 1
		}
		manifestCfg = nil
	}
	processStorage, err := newCLIStorage(manifestCfg)
	if err != nil {
		fmt.Fprintf(diagnostics, "[sandbox-ctl] local crypto: %v\n", err)
		return 1
	}
	defer processStorage.Close()
	keyFn := processStorage.CustomerKeyFunc()
	manifestFetcher := processStorage.Fetcher()
	localCodec := processStorage.LocalCodec()
	localRequired := processStorage.LocalRequired()

	// cgroup overrides.
	if *cgroupPath != "" {
		resolved, inherited, rerr := resolveCgroupPathArg(*cgroupPath)
		if rerr != nil {
			fmt.Fprintf(diagnostics, "[sandbox-ctl] --cgroup-path: %v\n", rerr)
			return 1
		}
		if inherited != nil {
			defer inherited.Close()
			cfg.Resources.Control.CgroupFD = int(inherited.Fd())
		}
		cfg.Resources.Control.CgroupPath = resolved
	}

	restoreR := *restoreRef

	// Register once before Admit. The resulting context cancels controller work,
	// while the same buffered signal stream is consumed later by ServeAndWait for
	// CH forwarding/escalation. This closes the Admit -> CH-start registration gap.
	runSignals := make(chan os.Signal, 4)
	signal.Notify(runSignals, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(runSignals)
	ctx, stopRunSignals := sandbox.RunSignalContext(context.Background(), runSignals)
	defer stopRunSignals()
	var liveOwner *artifact.LiveOwner
	if selected == executor.GVisor {
		if *prestarted || len(liveInputs) > 0 || needsRunLive(cfg, *fromRef, restoreR) {
			fmt.Fprintln(diagnostics, "gvisor does not support live sources")
			return 2
		}
		ctx = diskpolicy.WithOpaque(ctx)
	}
	if *prestarted || len(liveInputs) > 0 || needsRunLive(cfg, *fromRef, restoreR) {
		if *sandboxID == "" {
			*sandboxID = "sb-" + sandboxfile.NewFrozenGeneration()
		}
		liveOwner, err = prepareRunLive(context.Background(), processStorage, liveInputs, *enableCheckpoint, mode, br, *sandboxID, *pathID)
		if err != nil {
			fmt.Fprintf(diagnostics, "sandbox-ctl run: Live sources: %v\n", err)
			return 1
		}
		defer liveOwner.Close()
		processStorage = processStorage.WithLiveOwner(liveOwner)
	}

	// Restore mode dispatch.
	var currentRun *artifact.CurrentRun
	if *retainInstance != "" {
		currentRun = &artifact.CurrentRun{SandboxID: *sandboxID, InstanceID: *retainInstance, RunID: *currentRunID}
		if err := currentRun.Validate(); err != nil {
			fmt.Fprintln(diagnostics, "current disk retention requires --sandbox-id, --retain-instance and --run-id")
			return 2
		}
	}
	if restoreR != "" {
		return runRestore(ctx, cfg, presence, manifestCfg, restoreR,
			*sandboxID, *pathID, chBin, rd, br, *statsJSON, stdioMode, *pingFatal, *statsInterval, forwards, refLocations,
			manifestFetcher, keyFn, localCodec, localRequired, notifyReadiness, diagnostics, runRetentionOptions{
				NetworkReady: onNetworkReady, ReconfigureNetwork: *reconfigureNetwork,
				Executor: *requested, Checkpoint: *enableCheckpoint, Mode: *checkpointMode,
				CurrentRun: currentRun, RunID: *currentRunID, Storage: processStorage,
			})
	}

	var sourceLaunch sandbox.LaunchSpec
	if *fromRef != "" {
		source, openErr := sandbox.OpenRunSource(ctx, *fromRef, processStorage, refLocations)
		if openErr != nil {
			fmt.Fprintf(diagnostics, "sandbox-ctl run --from: %v\n", openErr)
			return 1
		}
		defer source.Close()
		var applyErr error
		cfg, sourceLaunch, applyErr = source.Apply(cfg, presence, config.ApplyFromOptions{ReplaceBoot: *replaceBoot})
		if applyErr != nil {
			fmt.Fprintf(diagnostics, "sandbox-ctl run --from: %v\n", applyErr)
			return 1
		}
		if *replaceBoot {
			if closeErr := source.Close(); closeErr != nil {
				fmt.Fprintf(diagnostics, "sandbox-ctl run --from: close source: %v\n", closeErr)
				return 1
			}
		}
		if sourceLaunch.Fetcher != nil {
			manifestFetcher = sourceLaunch.Fetcher
		}
		if sourceLaunch.Storage != nil {
			processStorage = sourceLaunch.Storage
		}
	}

	// Keep early input failures a single diagnostic on the selected log target.
	fmt.Fprintf(diagnostics, "sandbox-ctl run: executor requested=%s selected=%s source=cold\n", *requested, selected)
	exit, err := sandbox.Run(ctx, sandbox.RunOptions{
		Executor:           selected,
		EnableCheckpoint:   *enableCheckpoint,
		CheckpointMode:     *checkpointMode,
		CurrentRun:         currentRun,
		RunID:              *currentRunID,
		Cfg:                cfg,
		PortableConfig:     sourceLaunch.PortableConfig,
		SourceBinding:      sourceLaunch.SourceBinding,
		Storage:            processStorage,
		ManifestCfg:        manifestCfg,
		Fetcher:            manifestFetcher,
		BundleReader:       sourceLaunch.BundleReader,
		BundleFetcher:      sourceLaunch.BundleFetcher,
		CustomerKeyFn:      keyFn,
		LocalCodec:         localCodec,
		LocalRequired:      localRequired,
		RefLocations:       refLocations,
		SandboxID:          *sandboxID,
		PathID:             *pathID,
		CHBinary:           chBin,
		RuntimeRoot:        rd,
		BaseRoot:           br,
		StatsJSONPath:      *statsJSON,
		StatsInterval:      *statsInterval,
		StdioMode:          stdioMode,
		PingFatalThreshold: *pingFatal,
		Forwards:           forwards,
		NotifyReadiness:    notifyReadiness,

		OnSentryNetworkReady: onNetworkReady,
	})
	if err != nil {
		fmt.Fprintln(diagnostics, err)
		return 1
	}
	return exit
}

type runRetentionOptions struct {
	ReconfigureNetwork bool
	NetworkReady       func(context.Context) error
	Executor           string
	RunID              string
	Checkpoint         bool
	Mode               string
	CurrentRun         *artifact.CurrentRun
	Storage            *artifact.ProcessStorage
}

// runRestore parses the snapshot reference and waits on the SDK restore owner.
func runRestore(ctx context.Context, cfg *config.SandboxConfig, presence config.FieldPresence, manifestCfg *config.ManifestConfig,
	ref string, sandboxID, pathID, chBin, runDir, baseRoot, statsJSON string, stdioMode stdio.Mode, pingFatal int,
	statsInterval time.Duration, forwards []sandbox.ForwardSpec, refLocations config.RefLocations,
	fetcher fetch.Fetcher, keyFn ingest.CustomerKeyFunc, localCodec tarstream.Codec, localRequired bool,
	notifyReadiness sandbox.ReadinessNotify, diagnostics io.Writer, checkpointOptions ...runRetentionOptions,
) int {
	// Validate host-only restore policy before inspecting the remote reference or
	// constructing a Fetcher. restore.Run repeats this at its public boundary,
	// but the CLI owns NewFetcher and must not dial for an invalid config.
	var retention runRetentionOptions
	if len(checkpointOptions) > 0 {
		retention = checkpointOptions[0]
	}
	local := !strings.HasPrefix(ref, "manifest://") && !strings.HasPrefix(ref, "live://")
	if err := config.ValidateRestoreRequest(cfg, presence, retention.Executor, local); err != nil {
		fmt.Fprintln(diagnostics, err)
		return 1
	}

	var (
		snapshotPath string
		snapshotKey  string
		snapshotRef  string
	)
	if strings.HasPrefix(ref, "manifest://") || strings.HasPrefix(ref, "file://") || strings.HasPrefix(ref, "live://") {
		parsed, err := manifest.ParseRef(ref)
		if err != nil {
			fmt.Fprintln(diagnostics, err)
			return 2
		}
		switch parsed.Scheme {
		case manifest.RefSchemeLive:
			snapshotRef = parsed.String()
		case manifest.RefSchemeManifest:
			snapshotRef = parsed.String()
			snapshotKey = parsed.Path
			if manifestCfg == nil {
				fmt.Fprintln(diagnostics, "sandbox-ctl run --restore=manifest://: requires --manifest-config or MANIFEST_CONFIG")
				return 2
			}
		case manifest.RefSchemeFile:
			snapshotPath, err = refLocations.ResolveFile(parsed, "")
			if err != nil {
				fmt.Fprintln(diagnostics, err)
				return 2
			}
			if parsed.Location != "" || parsed.Digest != "" {
				snapshotRef = parsed.String()
			}
		}
	} else {
		snapshotPath = ref
	}

	runtime, err := runtimesdk.Restore(ctx, runtimesdk.RestoreSpec{
		Executor:            retention.Executor,
		Storage:             retention.Storage,
		EnableCheckpoint:    retention.Checkpoint,
		CheckpointMode:      retention.Mode,
		CurrentRun:          retention.CurrentRun,
		RunID:               retention.RunID,
		SnapshotPath:        snapshotPath,
		SnapshotManifestKey: snapshotKey,
		SnapshotRef:         snapshotRef,
		HostCfg:             cfg,
		HostPresence:        presence,
		ManifestCfg:         manifestCfg,
		Fetcher:             fetcher,
		CustomerKeyFn:       keyFn,
		LocalCodec:          localCodec,
		LocalRequired:       localRequired,
		RefLocations:        refLocations,
		SandboxID:           sandboxID,
		PathID:              pathID,
		CHBinary:            chBin,
		RuntimeRoot:         runDir,
		BaseRoot:            baseRoot,
		StatsJSONPath:       statsJSON,
		StatsInterval:       statsInterval,
		StdioMode:           stdioMode,
		PingFatalThreshold:  pingFatal,
		Forwards:            forwards,
		NotifyReadiness:     notifyReadiness,

		OnSentryNetworkReady:     retention.NetworkReady,
		ReconfigureSentryNetwork: retention.ReconfigureNetwork,
	})
	if err != nil {
		fmt.Fprintln(diagnostics, err)
		return 1
	}
	exit, err := sandbox.WaitRun(ctx, runtime)
	if err != nil {
		fmt.Fprintln(diagnostics, err)
		return 1
	}
	return exit
}

// forwardFlags collects repeated `--connect LOCAL:TARGET` / `LOCAL::TARGET`
// directives, parsing each into a sandbox.ForwardSpec as it is seen.
type forwardFlags []sandbox.ForwardSpec

func (f *forwardFlags) String() string {
	parts := make([]string, len(*f))
	for i, s := range *f {
		parts[i] = s.Raw
	}
	return strings.Join(parts, ",")
}

func (f *forwardFlags) Set(v string) error {
	spec, err := sandbox.ParseForwardSpec(v)
	if err != nil {
		return err
	}
	*f = append(*f, spec)
	return nil
}

// locateCH resolves the cloud-hypervisor binary with a fixed
// precedence: $SANDBOX_CH_PATH > directory of running sandbox-ctl
// executable > $PATH. The exe-dir fallback covers the release-bundle
// layout where helper binaries ship alongside the tool under
// bin/<arch>/; $PATH covers distro-installed equivalents.
func locateCH() (string, error) {
	if p := os.Getenv("SANDBOX_CH_PATH"); p != "" {
		return p, nil
	}
	p, err := util.LocateBinary("cloud-hypervisor")
	if err != nil {
		return "", fmt.Errorf("%w; or set $SANDBOX_CH_PATH", err)
	}
	return p, nil
}

// loadRunConfig loads the ordinary CLI config with key presence retained for
// Sandbox E inheritance. No task-specific provenance protocol is required.
func loadRunConfig(paths string, withPresence bool) (*config.SandboxConfig, config.FieldPresence, error) {
	if paths == "" {
		cfg := &config.SandboxConfig{}
		cfg.ApplyDefaults()
		return cfg, config.FieldPresence{}, nil
	}
	if withPresence {
		return config.LoadMergedWithPresence(strings.Split(paths, ":"))
	}
	cfg, err := config.LoadMerged(strings.Split(paths, ":"))
	return cfg, config.FieldPresence{}, err
}
