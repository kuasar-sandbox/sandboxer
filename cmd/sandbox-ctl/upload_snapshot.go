package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/layerlimit"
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
	mode := fs.String("mode", ctl.SnapshotModeLocal, "new directory payload carrier: local|bundle; existing carriers are inherited")
	manifestPath := fs.String("manifest-config", "", "storage/Bundle config YAML (overrides MANIFEST_CONFIG env); $MANIFEST_KEY supplies the customer key")
	toRefLocation := fs.String("to-ref-location", "", "publish to name=file:///absolute/path instead of the manifest store")
	refLocations := config.RefLocations{}
	fs.Var(refLocations, "ref-location", "trusted input ref location name=file:///absolute/path (repeatable)")
	var replaceRefs, reduceRefs repeatedFlag
	fs.Var(&replaceRefs, "replace-ref", "replace one reference OLD=NEW (repeatable for disjoint references)")
	fs.Var(&reduceRefs, "reduce-ref", "reduce a complete reference chain A=X, A, or any (disjoint from replacement rules)")
	skipVerifyRef := fs.Bool("skip-verify-ref", false, "skip replacement equivalence proof (identity and I/O checks remain enabled)")
	jsonOutput := fs.Bool("json", false, "print final roots, complete reference sets and removedRefs as JSON")
	deleteCheckpoint := fs.Bool("delete-checkpoint", false, "delete the exact local versions after successful publication")
	checkpointSources := fs.String("checkpoint-sources", "", "complete source graphs by directory (JSON array) for --delete-checkpoint")
	quiet := fs.Bool("quiet", false, "suppress progress logs on stderr")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *mode != ctl.SnapshotModeLocal && *mode != ctl.SnapshotModeBundle {
		fmt.Fprintf(os.Stderr, "%s: --mode %q invalid (want local|bundle)\n", command, *mode)
		return 2
	}
	input := fs.Arg(0)
	if input == "" || fs.NArg() != 1 {
		fmt.Fprintf(os.Stderr, "usage: sandbox-ctl %s [--mode local|bundle] [--manifest-config <file>] [--to-ref-location name=file:///path] [--ref-location name=file:///path ...] [--replace-ref OLD=NEW ...] [--reduce-ref A[=X] ...|--reduce-ref=any] [--skip-verify-ref] [--quiet] [--json] <artifact>\n", command)
		return 2
	}
	var cleanupSources []artifact.Checkpoint
	if *deleteCheckpoint {
		if err := json.Unmarshal([]byte(*checkpointSources), &cleanupSources); err != nil || cleanupSources == nil {
			fmt.Fprintln(os.Stderr, "--delete-checkpoint requires --checkpoint-sources with complete retention sets")
			return 2
		}
		for _, source := range cleanupSources {
			if source.Retain == nil {
				fmt.Fprintln(os.Stderr, "checkpoint sources require explicit retain, including []")
				return 2
			}
		}
	}
	rewrite, err := artifact.ParseRewriteOptions(replaceRefs, reduceRefs, *skipVerifyRef)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	logf := func(format string, values ...any) { fmt.Fprintf(os.Stderr, format+"\n", values...) }
	if *quiet {
		logf = func(string, ...any) {}
	}
	var targetName, targetDirectory string
	if *toRefLocation != "" {
		targetName, targetDirectory, err = parsePublishTarget(*toRefLocation, refLocations)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		// A target location also resolves source refs bearing that name when no
		// separate input mapping exists.
		refLocations[targetName] = targetDirectory
	}
	manifestCfg, loadErr := config.LoadManifestConfig(*manifestPath)
	if loadErr != nil {
		if *toRefLocation == "" || !errors.Is(loadErr, manifest.ErrConfigNotProvided) {
			fmt.Fprintln(os.Stderr, loadErr)
			return layerlimit.ExitStatus(err)
		}
		manifestCfg = nil
	}
	storage, err := newCLIStorage(manifestCfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return layerlimit.ExitStatus(err)
	}
	var publisher *artifact.Publisher
	if targetName == "" {
		publisher, err = artifact.NewManifestPublisher(storage, manifestCfg, refLocations, logf)
	} else {
		publisher, err = artifact.NewLocationPublisher(storage, targetName, targetDirectory, refLocations, logf)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, errors.Join(err, storage.Close()))
		return layerlimit.ExitStatus(err)
	}
	configured, err := publisher.WithMode(*mode)
	if err != nil {
		fmt.Fprintln(os.Stderr, errors.Join(err, publisher.Close(), storage.Close()))
		return layerlimit.ExitStatus(err)
	}
	publisher = configured
	ctx, stopSignals := commandContext()
	defer stopSignals()
	result, publishErr := publisher.PublishWithOptions(ctx, input, rewrite)
	closeErr := publisher.Close()
	if err := errors.Join(publishErr, closeErr); err != nil {
		fmt.Fprintln(os.Stderr, errors.Join(err, storage.Close()))
		return layerlimit.ExitStatus(err)
	}
	cleanupErr := error(nil)
	if *deleteCheckpoint {
		cleanupErr = storage.DeletePublishedDiffCheckpoints(ctx, result, cleanupSources...)
	}
	storageCloseErr := storage.Close()
	exitCode := 0
	if cleanupErr != nil {
		fmt.Fprintf(os.Stderr, "publication succeeded; checkpoint cleanup failed: %v\n", cleanupErr)
		exitCode = 79
	}
	if storageCloseErr != nil {
		fmt.Fprintln(os.Stderr, storageCloseErr)
		if exitCode == 0 {
			exitCode = 1
		}
	}
	if *jsonOutput {
		if storageCloseErr != nil {
			return exitCode
		}
		report, err := result.Report()
		if err == nil {
			err = json.NewEncoder(os.Stdout).Encode(report)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return layerlimit.ExitStatus(err)
		}
		return exitCode
	}
	if _, err := fmt.Fprintln(os.Stdout, result.Ref); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return layerlimit.ExitStatus(err)
	}
	return exitCode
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
