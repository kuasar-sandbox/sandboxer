package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"os"
	"path/filepath"
)

func exportEndedState(stateDir, runID, disk, output, mode, manifestPath string, locations config.RefLocations, jsonOutput bool) int {
	stateDir, err := filepath.Abs(stateDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	output, err = filepath.Abs(output)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	cfg, err := config.LoadManifestConfig(manifestPath)
	if errors.Is(err, manifest.ErrConfigNotProvided) {
		cfg = nil
		err = nil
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
	defer storage.Close()
	ctx, cancel := commandContext()
	defer cancel()
	result, err := storage.ExportEnded(ctx, artifact.EndedCaptureRequest{Directory: stateDir, RunID: runID, DiskName: disk, RefLocations: locations, Target: artifact.LocalCaptureTarget{Directory: output, Mode: mode}})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if result.Disk != nil {
		err = json.NewEncoder(os.Stdout).Encode(result.Disk.Disk)
	} else if jsonOutput {
		var report artifact.CaptureReport
		report, err = result.Sandbox.CaptureReport()
		if err == nil {
			err = json.NewEncoder(os.Stdout).Encode(report)
		}
	} else {
		fmt.Println(result.Sandbox.Ref)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}
