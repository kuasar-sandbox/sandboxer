package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandbox"
)

type repeatedFlag []string

func (f *repeatedFlag) String() string { return fmt.Sprint([]string(*f)) }
func (f *repeatedFlag) Set(value string) error {
	*f = append(*f, value)
	return nil
}

// publishCmd publishes either a strict Sandbox E or Snapshot S. The historical
// upload-snapshot command calls the same implementation as a thin CLI alias.
func publishCmd(args []string) int { return publishArtifactCmd("publish", args) }

func uploadSnapshotCmd(args []string) int { return publishArtifactCmd("upload-snapshot", args) }

func publishArtifactCmd(command string, args []string) int {
	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	manifestPath := fs.String("manifest-config", "", "storage configuration")
	toLocation := fs.String("to-ref-location", "", "named target: name=file:///absolute/path")
	output := fs.String("output", "", "anonymous output directory")
	mode := fs.String("mode", "local", "new directory payload carrier: local|bundle; existing artifacts retain their format")
	sourceDir := fs.String("source-dir", "", "trusted directory for relative source references")
	diskName := fs.String("disk", "", "select one named data disk from E/S")
	from := fs.String("from", "", "assemble E from a flattened image")
	configPaths := fs.String("config", "", "sandbox configuration for --from")
	locations := config.RefLocations{}
	fs.Var(locations, "ref-location", "trusted source location (repeatable)")
	var replacements, reductions repeatedFlag
	fs.Var(&replacements, "replace-ref", "replace OLD=NEW")
	fs.Var(&reductions, "reduce-ref", "reduce a reference chain")
	skip := fs.Bool("skip-verify-ref", false, "skip equivalence proof")
	jsonOutput := fs.Bool("json", false, "print publication report")
	quiet := fs.Bool("quiet", false, "suppress progress")
	gateFD := fs.Int("live-gate-fd", -1, "managed one-session Unix control descriptor for --live=fd:3")
	var liveFlag optionalLiveFlag
	fs.Var(&liveFlag, "live", "serve frozen artifacts: --live[=uds:/path|tcp:host:port|fd:N|dry-run]")
	liveOptions := live.ServiceOptions{MaxSessions: 10}
	fs.IntVar(&liveOptions.MaxSessions, "max-sessions", 10, "Live authenticated session limit")
	fs.DurationVar(&liveOptions.Timeout, "timeout", 0, "Live admission window from ready")
	fs.DurationVar(&liveOptions.SessionTimeout, "session-timeout", 0, "Live authenticated session deadline")
	fs.DurationVar(&liveOptions.InitTimeout, "init-timeout", 0, "Live first authentication deadline")
	fs.DurationVar(&liveOptions.IdleTimeout, "idle-timeout", 0, "Live idle deadline after a successful session")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	explicit := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	bad := func(e error) int { fmt.Fprintln(os.Stderr, e); return 2 }
	if err := validateLiveFlags(liveFlag, liveOptions, explicit); err != nil {
		return bad(err)
	}
	if *mode != "local" && *mode != "bundle" {
		return bad(errors.New("publish mode must be local or bundle"))
	}
	if explicit["disk"] && *diskName == "" {
		return bad(errors.New("publish disk name cannot be empty"))
	}
	if fs.NArg() > 1 || (*from == "") == (fs.NArg() == 0) || (*from != "") != (*configPaths != "") {
		return bad(errors.New("publish requires SOURCE or --from IMG --config CONFIG"))
	}
	if explicit["output"] && explicit["to-ref-location"] {
		return bad(errors.New("publish accepts one target"))
	}
	if explicit["output"] && *output == "" || explicit["to-ref-location"] && *toLocation == "" {
		return bad(errors.New("publish target cannot be empty"))
	}
	hasRewrite := explicit["replace-ref"] || explicit["reduce-ref"] || explicit["skip-verify-ref"]
	if explicit["live-gate-fd"] && (!liveFlag.enabled || liveFlag.value != "fd:3" || *gateFD != 4 || hasRewrite || explicit["session-timeout"]) {
		return bad(errors.New("managed Live gate requires --live=fd:3 --live-gate-fd=4 without rewrites or timeouts"))
	}
	if (*diskName != "" || *from != "") && hasRewrite || *from != "" && explicit["disk"] {
		return bad(errors.New("selected disk and assembly sources do not accept rewrite or disk reselection"))
	}
	target := artifact.PublicationTarget{Kind: artifact.PublicationStore}
	if liveFlag.enabled {
		target.Kind = artifact.PublicationLive
	}
	var err error
	if *output != "" {
		target.Kind = artifact.PublicationDirectory
		target.Directory, err = filepath.Abs(*output)
	} else if *toLocation != "" {
		target.Kind = artifact.PublicationDirectory
		target.Location, target.Directory, err = parsePublishTarget(*toLocation, locations)
		if err == nil {
			locations[target.Location] = target.Directory
		}
	}
	if err != nil {
		return bad(err)
	}
	if *sourceDir != "" {
		*sourceDir, err = filepath.Abs(*sourceDir)
		if err != nil {
			return bad(err)
		}
	}
	rewrite, err := artifact.ParseRewriteOptions(replacements, reductions, *skip)
	if err != nil {
		return bad(err)
	}
	input := artifact.FrozenPublishSource{Reference: fs.Arg(0), Directory: *sourceDir, DiskName: *diskName}
	if strings.HasSuffix(input.Reference, ".disk-checkpoint") && (hasRewrite || explicit["disk"]) {
		return bad(errors.New("disk checkpoint does not accept selection or rewrite"))
	}
	// Descriptor-relative resolution stays internal and never rewrites public output.
	if *from == "" && !strings.Contains(input.Reference, "://") {
		path := input.Reference
		if !filepath.IsAbs(path) && input.Directory != "" {
			path = filepath.Join(input.Directory, path)
		}
		path, err = filepath.Abs(path)
		if err != nil {
			return bad(err)
		}
		input.Reference = path
		if filepath.Ext(path) == ".json" {
			if explicit["disk"] || hasRewrite {
				return bad(errors.New("Disk descriptor does not accept disk selection or rewrite"))
			}
			raw, e := readDiskDescriptor(path)
			if e != nil {
				fmt.Fprintln(os.Stderr, e)
				return 1
			}
			disk, e := config.ParseCapturedDisk(raw, filepath.Dir(path))
			if e != nil {
				return bad(e)
			}
			input = artifact.FrozenPublishSource{Disk: &disk, Directory: filepath.Dir(path)}
		}
	}
	var cfg *config.ManifestConfig
	if !retainsEntireDisk(input.Disk) {
		cfg, err = config.LoadManifestConfig(*manifestPath)
		if errors.Is(err, manifest.ErrConfigNotProvided) {
			err = nil
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	storage, err := newCLIStorage(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	ctx, cancel := commandContext()
	defer cancel()
	if liveFlag.enabled {
		var gate *publishGate
		if *gateFD >= 0 {
			gate, err = openPublishGate(*gateFD)
			if err != nil {
				_ = storage.Close()
				fmt.Fprintln(os.Stderr, err)
				return 1
			}
			defer gate.control.Close()
		}
		err := runLivePublish(ctx, storage, input, locations, rewrite, liveFlag.value, liveOptions, *jsonOutput, os.Stdout, os.Stderr, gate)
		err = errors.Join(err, storage.Close())
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return 0
	}
	if input.Disk != nil || input.DiskName != "" || strings.HasSuffix(input.Reference, ".disk-checkpoint") {
		result, e := storage.PublishDisk(ctx, artifact.PublishDiskRequest{Mode: *mode, Source: input, Target: target, RefLocations: locations})
		e = errors.Join(e, storage.Close())
		if e == nil {
			report, re := result.Report()
			e = re
			if e == nil {
				e = json.NewEncoder(os.Stdout).Encode(struct {
					Disk artifact.DiskV1 `json:"disk"`
					artifact.DiskReport
				}{result.Disk, report})
			}
		}
		if e != nil {
			fmt.Fprintln(os.Stderr, e)
			return 1
		}
		return 0
	}
	logf := func(f string, a ...any) {
		if !*quiet {
			fmt.Fprintf(os.Stderr, f+"\n", a...)
		}
	}
	publisher, err := artifact.NewPublisher(storage, target, locations, logf)
	if err != nil {
		fmt.Fprintln(os.Stderr, errors.Join(err, storage.Close()))
		return 1
	}
	configured, err := publisher.WithMode(*mode)
	if err != nil {
		_ = publisher.Close()
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	publisher = configured
	var result artifact.PublishResult
	if *from != "" {
		result, err = publishAssembly(ctx, publisher, storage, *from, *configPaths, locations)
	} else {
		result, err = publisher.PublishFrozen(ctx, input, rewrite)
	}
	err = errors.Join(err, publisher.Close(), storage.Close())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if *jsonOutput {
		report, e := result.Report()
		if e == nil {
			e = json.NewEncoder(os.Stdout).Encode(report)
		}
		if e != nil {
			fmt.Fprintln(os.Stderr, e)
			return 1
		}
	} else {
		if _, err := fmt.Fprintln(os.Stdout, result.Ref); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	return 0
}

// A validated standalone Disk with known capacity and only portable layers
// needs neither source I/O nor a publication target. Other inputs may need
// local encryption policy even if they ultimately retain all selected layers.
func retainsEntireDisk(disk *artifact.DiskV1) bool {
	if disk == nil || disk.Size == nil {
		return false
	}
	for _, raw := range append([]string{disk.Base}, disk.BaseFromRefs...) {
		ref, err := manifest.ParseBaseRef(raw)
		if err != nil || !ref.Portable() || ref.Scheme == manifest.RefSchemeLive {
			return false
		}
	}
	return true
}

func publishAssembly(ctx context.Context, publisher *artifact.Publisher, storage *artifact.ProcessStorage, raw, paths string, locations config.RefLocations) (artifact.PublishResult, error) {
	cfg, err := config.LoadMerged(strings.Split(paths, ":"))
	if err != nil {
		return artifact.PublishResult{}, err
	}
	image, err := sandbox.OpenFlattenedImage(ctx, raw, storage, locations)
	if err != nil {
		return artifact.PublishResult{}, err
	}
	defer image.Close()
	opener := sandbox.FileStreamOpener(func(ctx context.Context, path string, ref manifest.Ref) (fetch.Stream, error) {
		return storage.OpenFileWithLocations(ctx, path, ref, locations)
	})
	portable, err := sandbox.PrepareSandboxEConfig(ctx, cfg, image.ImageConfig, locations, storage.LocalCodec(), storage.LocalRequired(), opener)
	if err != nil {
		return artifact.PublishResult{}, err
	}
	logical, err := sandbox.AssembleSandboxE(ctx, image, portable)
	if err != nil {
		return artifact.PublishResult{}, err
	}
	bindings, err := config.PortableDiskSourcePaths(cfg, portable)
	if err != nil {
		return artifact.PublishResult{}, err
	}
	return publisher.PublishSandboxGraph(ctx, logical, "", bindings)
}

// parsePublishTarget gives disk export and publication the same target syntax
// and rejects conflicting input mappings before either command opens a source.
func parsePublishTarget(raw string, inputs config.RefLocations) (name, directory string, err error) {
	target := config.RefLocations{}
	if err = target.Set(raw); err != nil {
		return "", "", err
	}
	for name, directory = range target {
		if inputDirectory, exists := inputs[name]; exists && inputDirectory != directory {
			return "", "", fmt.Errorf("publish target ref location %q conflicts with input ref location: %q != %q", name, directory, inputDirectory)
		}
	}
	return name, directory, nil
}

// Disk JSON has a separate 1 MiB contract. Never grow the ordinary ctl frame
// or allocate an unbounded file supplied through its small result handle.
func readDiskDescriptor(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(f, config.MaxPortableConfigBytes+1))
	err = errors.Join(err, f.Close())
	if err != nil {
		return nil, err
	}
	if len(raw) > config.MaxPortableConfigBytes {
		return nil, errors.New("disk descriptor exceeds size limit")
	}
	return raw, nil
}
