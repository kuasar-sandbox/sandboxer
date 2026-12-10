package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/layerlimit"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandbox"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"golang.org/x/sys/unix"
)

func exportCmd(args []string) int {
	fs := flag.NewFlagSet("export", flag.ContinueOnError)
	checkpoint := fs.String("checkpoint", "", "create a named local disk checkpoint")
	sourceRef := fs.String("source-ref", "", "offline saved Sandbox E or Snapshot S")
	sourceDir := fs.String("source-dir", "", "root for relative saved source refs")
	diskName := fs.String("disk", "", "export only this saved data disk")
	jsonOutput := fs.Bool("json", false, "emit JSON; uploads include complete artifact reference reports")
	sandboxID := fs.String("sandbox-id", "", "live sandbox id; optional output alias for image assembly")
	pathID := fs.String("path-id", "", "live run-root directory leaf (takes precedence over --sandbox-id)")
	from := fs.String("from", "", "flattened EROFS reference for image-to-Sandbox-E assembly")
	configPath := fs.String("config", "", "assembly sandbox.yaml path(s), ':'-separated (or SANDBOX_CONFIG)")
	outDir := fs.String("output", "", "local output directory")
	upload := fs.Bool("upload", false, "publish artifacts; offline disk --to-ref-location overrides the manifest store")
	mode := fs.String("mode", ctl.SnapshotModeLocal, "local carrier: local|bundle")
	resume := fs.Bool("resume", false, "live export: keep the sandbox running")
	runRoot := fs.String("run-root", "", "tmpfs run root (or SANDBOX_RUN_ROOT; default /run/sandbox)")
	manifestPath := fs.String("manifest-config", "", "storage config YAML (or MANIFEST_CONFIG)")
	timeoutS := fs.Int("timeout", 0, "seconds to wait for export_done (0 = indefinite)")
	refLocations := config.RefLocations{}
	fs.Var(refLocations, "ref-location", "trusted input ref location name=file:///absolute/path (repeatable)")
	toRefLocation := fs.String("to-ref-location", "", "offline disk export with --upload: publish to name=file:///absolute/path instead of the manifest store")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "export: unexpected positional arguments")
		return 2
	}
	if *mode != ctl.SnapshotModeLocal && *mode != ctl.SnapshotModeBundle {
		fmt.Fprintf(os.Stderr, "export: --mode %q invalid (want local|bundle)\n", *mode)
		return 2
	}
	toRefLocationSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "to-ref-location" {
			toRefLocationSet = true
		}
	})
	if *sourceRef != "" || *sourceDir != "" || *diskName != "" {
		allowed := map[string]bool{"source-ref": true, "source-dir": true, "disk": true, "upload": true, "output": true, "manifest-config": true, "json": true, "ref-location": true, "to-ref-location": true, "timeout": true, "mode": true}
		var incompatible string
		fs.Visit(func(f *flag.Flag) {
			if !allowed[f.Name] {
				incompatible = f.Name
			}
		})
		if incompatible != "" || *diskName == "" || *sourceRef == "" || *upload == (*outDir != "") || *timeoutS < 0 || toRefLocationSet && !*upload {
			fmt.Fprintln(os.Stderr, "export: offline disk export requires --source-ref REF --disk NAME and one of --output DIR or --upload; --to-ref-location requires --upload; incompatible option:", incompatible)
			return 2
		}
		var target config.RefLocations
		if toRefLocationSet {
			name, directory, err := parsePublishTarget(*toRefLocation, refLocations)
			if err != nil {
				fmt.Fprintf(os.Stderr, "export: %v\n", err)
				return 2
			}
			target = config.RefLocations{name: directory}
		}
		cfg, err := config.LoadManifestConfig(*manifestPath)
		if err != nil && !errors.Is(err, manifest.ErrConfigNotProvided) {
			fmt.Fprintf(os.Stderr, "export: %v\n", err)
			return 1
		}
		if toRefLocationSet && cfg == nil {
			cfg = &config.ManifestConfig{Crypto: manifestcrypto.Config{Chunk: "aes", Manifest: "aes"}}
		}
		storage, err := newCLIStorage(cfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "export: %v\n", err)
			return 1
		}
		ctx := context.Background()
		if *timeoutS != 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, time.Duration(*timeoutS)*time.Second)
			defer cancel()
		}
		req := artifact.ExportDiskRequest{Mode: *mode, SourceRef: *sourceRef, SourceDir: *sourceDir, DiskName: *diskName, OutputDir: *outDir, Upload: *upload, RefLocations: refLocations, ToRefLocation: target}
		var result any
		if *upload && *jsonOutput {
			var exported artifact.DiskExportResult
			exported, err = storage.ExportDiskWithReport(ctx, req)
			if err == nil {
				var report artifact.DiskReport
				report, err = exported.Report()
				result = struct {
					Disk artifact.DiskV1 `json:"disk"`
					artifact.DiskReport
				}{Disk: exported.Disk, DiskReport: report}
			}
		} else {
			result, err = storage.ExportDisk(ctx, req)
		}
		if err = errors.Join(err, storage.Close()); err == nil {
			err = json.NewEncoder(os.Stdout).Encode(result)
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "export: %v\n", err)
			return 1
		}
		return 0
	}
	modeSet := false
	manifestSet := false
	refLocationSet := false
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "mode":
			modeSet = true
		case "manifest-config":
			manifestSet = true
		case "ref-location":
			refLocationSet = true
		}
	})
	if toRefLocationSet {
		fmt.Fprintln(os.Stderr, "export: --to-ref-location is supported only for offline disk export with --upload")
		return 2
	}
	if *upload && modeSet {
		fmt.Fprintln(os.Stderr, "export: --upload and explicit --mode are mutually exclusive")
		return 2
	}
	if *checkpoint != "" && (*upload || *from != "") {
		fmt.Fprintln(os.Stderr, "export: --checkpoint cannot be combined with --upload or --from")
		return 2
	}
	if *checkpoint == "" && *upload == (*outDir != "") {
		fmt.Fprintln(os.Stderr, "export: exactly one of --output or --upload is required")
		return 2
	}
	if *from == "" && *sandboxID == "" && *pathID == "" {
		fmt.Fprintln(os.Stderr, "export: live mode requires --sandbox-id or --path-id")
		return 2
	}
	if *sandboxID != "" {
		if err := validateSandboxIDArg(*sandboxID); err != nil {
			fmt.Fprintf(os.Stderr, "export: --sandbox-id: %v\n", err)
			return 2
		}
	}
	if *pathID != "" {
		if err := validatePathIDArg(*pathID); err != nil {
			fmt.Fprintf(os.Stderr, "export: --path-id: %v\n", err)
			return 2
		}
	}
	if *from != "" && *resume {
		fmt.Fprintln(os.Stderr, "export: image assembly with --from does not accept --resume")
		return 2
	}
	if *from != "" && *pathID != "" {
		fmt.Fprintln(os.Stderr, "export: image assembly with --from does not accept --path-id")
		return 2
	}
	if *from == "" && *configPath != "" {
		fmt.Fprintln(os.Stderr, "export: live mode does not accept --config")
		return 2
	}
	if *timeoutS < 0 {
		fmt.Fprintln(os.Stderr, "export: --timeout must be >= 0")
		return 2
	}
	if *from == "" && (manifestSet || refLocationSet) {
		fmt.Fprintln(os.Stderr, "export: live mode uses the running sandbox storage/ref bindings; --manifest-config and --ref-location are offline-only")
		return 2
	}
	if *outDir != "" {
		abs, err := prepareArtifactOutputDir(*outDir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "export: output directory: %v\n", err)
			return 1
		}
		*outDir = abs
	}
	if *from != "" {
		if *configPath == "" {
			*configPath = os.Getenv("SANDBOX_CONFIG")
		}
		if *configPath == "" {
			fmt.Fprintln(os.Stderr, "export: image assembly requires --config or SANDBOX_CONFIG")
			return 2
		}
		return assembleSandboxEExport(*from, *configPath, *sandboxID, *outDir, *upload, *mode, *manifestPath, refLocations, *timeoutS, *jsonOutput)
	}
	targetPathID, err := resolveTargetPathID(*sandboxID, *pathID)
	if err != nil {
		fmt.Fprintf(os.Stderr, "export: target path: %v\n", err)
		return 2
	}
	return liveExport(targetPathID, *outDir, *upload, *mode, modeSet, *resume, *runRoot, *timeoutS, *jsonOutput, *checkpoint)
}

func prepareArtifactOutputDir(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return "", err
	}
	info, err := os.Lstat(abs)
	if err != nil {
		return "", err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return "", errors.New("path must be a real directory, not a symlink or non-directory")
	}
	fd, err := unix.Open(abs, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return "", err
	}
	if err := unix.Close(fd); err != nil {
		return "", err
	}
	return abs, nil
}

func liveExport(pathID, outDir string, upload bool, mode string, modeSet, resume bool, runRoot string, timeoutS int, jsonOutput bool, checkpointIDs ...string) int {
	if runRoot == "" {
		runRoot = os.Getenv("SANDBOX_RUN_ROOT")
	}
	if runRoot == "" {
		runRoot = "/run/sandbox"
	}
	ctlSock := filepath.Join(runRoot, pathID, "ctl.sock")
	conn, err := net.DialTimeout("unix", ctlSock, 5*time.Second)
	if err != nil {
		fmt.Fprintf(os.Stderr, "export: dial %s: %v\n", ctlSock, err)
		return 1
	}
	defer conn.Close()
	if timeoutS > 0 {
		_ = conn.SetDeadline(time.Now().Add(time.Duration(timeoutS) * time.Second))
	}
	req := ctl.Request{Type: ctl.TypeExportRequest, OutDir: outDir, Upload: upload, ResumeAfter: resume}
	if upload && jsonOutput {
		req.Type = ctl.TypeExportReportRequest
	}
	if len(checkpointIDs) > 0 && checkpointIDs[0] != "" {
		req.Type = ctl.TypeCheckpointExportRequest
		req.CheckpointID = checkpointIDs[0]
	}
	if modeSet {
		req.Mode = mode
	}
	if err := ctl.WriteMessage(conn, &req); err != nil {
		fmt.Fprintf(os.Stderr, "export: send request: %v\n", err)
		return 1
	}
	var resp ctl.Response
	if upload && jsonOutput {
		resp, err = ctl.ReadExportReportResponse(conn)
	} else {
		err = ctl.ReadMessage(conn, &resp)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "export: receive response: %v\n", err)
		return 1
	}
	if resp.Type == ctl.TypeError {
		if resp.Code == layerlimit.RejectedCode {
			fmt.Fprintln(os.Stderr, resp.Msg)
			return layerlimit.RejectedExitCode
		}
		if resp.Code == layerlimit.Code {
			fmt.Fprintln(os.Stderr, resp.Msg)
			return layerlimit.ExitCode
		}
		if resp.Code == layerlimit.RejectedCode {
			fmt.Fprintln(os.Stderr, resp.Msg)
			return layerlimit.RejectedExitCode
		}
		if resp.Code == layerlimit.Code {
			fmt.Fprintln(os.Stderr, resp.Msg)
			return layerlimit.ExitCode
		}
		if errors.Is(ctl.CaptureError(resp), ctl.ErrCheckpointUnsupported) {
			fmt.Fprintln(os.Stderr, ctl.CaptureError(resp))
			return 78
		}
		fmt.Fprintf(os.Stderr, "export: error from sandbox: %s\n", resp.Msg)
		return 1
	}
	return printExportResult(upload, resp, jsonOutput)
}

func assembleSandboxEExport(raw, configPaths, sandboxID, outDir string, upload bool, mode, manifestPath string, locations config.RefLocations, timeoutS int, jsonOutput bool) (exitCode int) {
	ctx, stopSignals := commandContext()
	defer stopSignals()
	if timeoutS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(timeoutS)*time.Second)
		defer cancel()
	}
	cfg, err := config.LoadMerged(strings.Split(configPaths, ":"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	manifestCfg, err := config.LoadManifestConfig(manifestPath)
	if err != nil {
		if !errors.Is(err, manifest.ErrConfigNotProvided) {
			fmt.Fprintf(os.Stderr, "export: manifest config: %v\n", err)
			return 1
		}
		manifestCfg = nil
	}
	storage, err := newCLIStorage(manifestCfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "export: local crypto: %v\n", err)
		return 1
	}
	storageOpen := true
	defer func() {
		if storageOpen {
			_ = storage.Close()
		}
	}()
	image, err := sandbox.OpenFlattenedImage(ctx, raw, storage, locations)
	if err != nil {
		fmt.Fprintf(os.Stderr, "export: %v\n", err)
		return 1
	}
	imageOpen := true
	defer func() {
		if imageOpen {
			_ = image.Close()
		}
	}()
	opener := sandbox.FileStreamOpener(func(ctx context.Context, path string, ref manifest.Ref) (fetch.Stream, error) {
		return storage.OpenFileWithLocations(ctx, path, ref, locations)
	})
	portable, err := sandbox.PrepareSandboxEConfig(ctx, cfg, image.ImageConfig, locations, storage.LocalCodec(), storage.LocalRequired(), opener)
	if err != nil {
		fmt.Fprintf(os.Stderr, "export: config: %v\n", err)
		return 1
	}
	if sandboxID == "" {
		sandboxID = "assembly"
	}
	// Assembling E changes metadata around the existing image payload. Its
	// file carrier is inherited independently of the requested generation mode.
	if format := carrier.Of(image.FullStream).Format; !upload && format != "" {
		mode = format
	}
	bundleTarget := !upload && mode == ctl.SnapshotModeBundle
	var admission store.WriteAdmission
	if bundleTarget {
		if manifestCfg == nil || storage.CustomerKeyFunc() == nil {
			fmt.Fprintln(os.Stderr, "export: Bundle mode requires manifest configuration and customer key")
			return 1
		}
		admission, err = manifestCfg.WriteAdmission(ctx)
		if err != nil {
			fmt.Fprintf(os.Stderr, "export: Bundle admission: %v\n", err)
			return 1
		}
	}
	dependencyPlan, err := sandbox.PrepareSandboxDependencyPlan(ctx, sandbox.RunOptions{
		Cfg: cfg, PortableConfig: portable, ManifestCfg: manifestCfg,
		Fetcher: storage.Fetcher(), RefLocations: locations,
		CustomerKeyFn: storage.CustomerKeyFunc(), LocalCodec: storage.LocalCodec(), LocalRequired: storage.LocalRequired(),
	}, make([]bool, 1+len(portable.Boot.Disks)), outDir, admission, bundleTarget, upload && jsonOutput)
	if err != nil {
		fmt.Fprintf(os.Stderr, "export: dependencies: %v\n", err)
		return 1
	}
	dependencyPlanOpen := true
	defer func() {
		if dependencyPlanOpen {
			if closeErr := dependencyPlan.Close(); closeErr != nil {
				fmt.Fprintf(os.Stderr, "export: close dependency plan: %v\n", closeErr)
				exitCode = 1
			}
		}
	}()
	sink, err := newAssemblyArtifactSink(outDir, sandboxID, upload, mode, manifestCfg, storage, admission, dependencyPlan.Refs())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	sinkOpen := true
	defer func() {
		if sinkOpen {
			if closeErr := sink.Close(); closeErr != nil {
				fmt.Fprintf(os.Stderr, "export: close artifact sink: %v\n", closeErr)
				exitCode = 1
			}
		}
	}()
	replacements, err := dependencyPlan.Emit(ctx, sink, nil)
	planCloseErr := dependencyPlan.Close()
	dependencyPlanOpen = false
	if err != nil || planCloseErr != nil {
		fmt.Fprintf(os.Stderr, "export: dependencies: %v\n", errors.Join(err, planCloseErr))
		return 1
	}
	portable, err = portable.RewriteDiskArtifactRefs(replacements)
	if err != nil {
		fmt.Fprintf(os.Stderr, "export: dependency refs: %v\n", err)
		return 1
	}
	logical, err := sandbox.AssembleSandboxE(ctx, image, portable)
	if err != nil {
		fmt.Fprintf(os.Stderr, "export: build Sandbox E: %v\n", err)
		return 1
	}
	ref, path, err := sink.AbsorbSandbox(ctx, logical)
	if err == nil {
		err = sink.CommitSandbox(ctx, ref, path)
	}
	if err == nil {
		err = sink.Close()
		sinkOpen = false
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "export: write Sandbox E: %v\n", err)
		return 1
	}
	ref, path, err = snapshot.CommittedArtifactRef(sink, ref, path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "export: committed identity: %v\n", err)
		return 1
	}
	resp := ctl.Response{Type: ctl.TypeExportDone, SandboxRef: ref, SandboxPath: path}
	if parsed, err := manifest.ParseRef(ref); err == nil && parsed.Scheme == manifest.RefSchemeManifest {
		resp.SandboxManifestKey = parsed.Path
	}
	if upload && jsonOutput {
		before := dependencyPlan.OriginalRefs()
		input, err := assemblyInputReference(raw)
		if err == nil {
			before = append(before, input)
			var result artifact.PublishResult
			result, err = artifact.NewSandboxPublishResult(ref, portable, before)
			if err == nil {
				resp.ExportReferences = &ctl.ExportReferences{SandboxRefs: result.SandboxRefs, RemovedRefs: result.RemovedRefs}
			}
		}
		imageOpen, storageOpen = false, false
		err = errors.Join(err, image.Close(), storage.Close())
		if err != nil {
			fmt.Fprintf(os.Stderr, "export: finalize upload report: %v\n", err)
			return 1
		}
	}
	return printExportResult(upload, resp, jsonOutput)
}

// The flattened image has one explicit carrier (no Bundle fallback selection).
// Keep its complete local scope for the operation delta until Report projects it.
func assemblyInputReference(raw string) (string, error) {
	if !strings.HasPrefix(raw, "file://") && !strings.HasPrefix(raw, "manifest://") {
		path, err := filepath.Abs(raw)
		if err != nil {
			return "", err
		}
		return (manifest.Ref{Scheme: manifest.RefSchemeFile, Path: path}).String(), nil
	}
	ref, err := manifest.ParseRef(raw)
	if err != nil {
		return "", err
	}
	if ref.Scheme == manifest.RefSchemeFile && ref.Location == "" {
		ref.Path, err = filepath.Abs(ref.Path)
	}
	return ref.String(), err
}

func newAssemblyArtifactSink(outDir, sandboxID string, upload bool, mode string, manifestCfg *config.ManifestConfig, storage *artifact.ProcessStorage, admission store.WriteAdmission, refs []string) (snapshot.ArtifactSink, error) {
	if upload {
		if manifestCfg == nil || manifestCfg.Store.Endpoint == "" || storage.CustomerKeyFunc() == nil {
			return nil, errors.New("export upload requires manifest store configuration")
		}
		ing, err := manifestCfg.NewIngester(storage.CustomerKeyFunc(), nil)
		if err != nil {
			return nil, err
		}
		return snapshot.NewIngestSink(ing, nil), nil
	}
	if mode == ctl.SnapshotModeBundle {
		bundle, err := snapshot.NewPlannedBundleSink(outDir, sandboxID, manifestCfg, storage.CustomerKeyFunc(), admission, refs, nil)
		return bundle, err
	}
	return snapshot.NewFileSink(outDir, sandboxID, storage.LocalCodec(), storage.LocalRequired(), nil), nil
}

func printExportResult(upload bool, resp ctl.Response, jsonOutput bool) int {
	if jsonOutput {
		if upload {
			return printExportReportJSON(resp)
		}
		return printCaptureJSON(resp, artifact.RoleSandbox)
	}
	if upload {
		fmt.Fprintf(os.Stderr, "export done: pause_ms=%d dump_ms=%d\n", resp.WallclockPauseMs, resp.WallclockDumpMs)
		fmt.Println(resp.SandboxManifestKey)
		return 0
	}
	resp = captureHumanResponse(resp)
	fmt.Printf("export done: pause_ms=%d dump_ms=%d\n", resp.WallclockPauseMs, resp.WallclockDumpMs)
	if resp.SandboxPath != "" {
		fmt.Printf("  Sandbox E: %s\n", resp.SandboxPath)
	}
	if resp.SandboxRef != "" {
		fmt.Printf("  ref:       %s\n", resp.SandboxRef)
	}
	return 0
}

func printExportReportJSON(resp ctl.Response) int {
	if resp.Type != ctl.TypeExportDone || resp.ExportReferences == nil {
		fmt.Fprintln(os.Stderr, "export: missing completed upload reference report")
		return 1
	}
	report, err := (artifact.PublishResult{
		Role: artifact.RoleSandbox, Ref: resp.SandboxRef, Refs: true,
		SandboxRefs: resp.ExportReferences.SandboxRefs, RemovedRefs: resp.ExportReferences.RemovedRefs,
	}).Report()
	if err == nil {
		err = report.Validate(artifact.RoleSandbox)
	}
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(report)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "export: invalid upload reference report: %v\n", err)
		return 1
	}
	return 0
}
