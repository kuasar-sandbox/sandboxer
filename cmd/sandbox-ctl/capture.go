package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/layerlimit"
)

// captureCommand parses only the fields owned by this operation. Removed
// upload/creation flags are rejected by flag before any source or target I/O.
func captureCommand(operation string, args []string) int {
	fs := flag.NewFlagSet(operation, flag.ContinueOnError)
	checkpoint := operation == "checkpoint create"
	memory := operation == "snapshot"
	sandboxID := fs.String("sandbox-id", "", "running sandbox identity")
	pathID := fs.String("path-id", "", "running instance directory leaf")
	runRoot := fs.String("run-root", "", "runtime root (or SANDBOX_RUN_ROOT)")
	jsonOutput := fs.Bool("json", false, "print the complete local result as JSON")
	resume := fs.Bool("resume", false, "resume after capture (not supported by memory checkpoints)")
	mode := fs.String("mode", ctl.SnapshotModeLocal, "local carrier: local|bundle")
	timeout := fs.Int("timeout", 0, "seconds to wait (0 = indefinite)")
	var output, id, disk, stateDir, runID, manifestPath string
	var noWait, dropCaches bool
	mergeRef := true
	locations := config.RefLocations{}
	if checkpoint {
		fs.StringVar(&id, "checkpoint", "", "unique checkpoint ID within the owner")
		fs.BoolVar(&memory, "snapshot", false, "include memory and retire the original running instance")
		fs.BoolVar(&noWait, "no-wait-for-previous-memory-save", false, "accepted compatibility input; memory save ownership is managed by the Runtime")
	} else {
		fs.StringVar(&output, "output", "", "ordinary local capture directory")
	}
	if !memory || checkpoint {
		fs.StringVar(&disk, "disk", "", "capture one named data disk")
	}
	if memory || checkpoint {
		fs.BoolVar(&dropCaches, "drop-caches", false, "request best-effort guest cache dropping")
		fs.BoolVar(&mergeRef, "merge-ref", true, "merge local parent memory")
	}
	if operation == "export" {
		fs.StringVar(&stateDir, "state-dir", "", "retained state directory of an ended instance")
		fs.StringVar(&runID, "run-id", "", "exact ended run ID")
		fs.StringVar(&manifestPath, "manifest-config", "", "ended-source storage and key configuration")
		fs.Var(locations, "ref-location", "trusted input location mapping (repeatable)")
	}
	if err := fs.Parse(args); err != nil {
		return 2
	}
	explicit := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	bad := func(err error) int { fmt.Fprintf(os.Stderr, "%s: %v\n", operation, err); return 2 }
	if explicit["disk"] && disk == "" {
		return bad(errors.New("disk name cannot be empty"))
	}
	if checkpoint && explicit["mode"] {
		return bad(errors.New("checkpoint create does not accept mode; set --checkpoint-mode when starting the instance"))
	}
	if fs.NArg() != 0 || *timeout < 0 {
		return bad(errors.New("unexpected arguments or negative timeout"))
	}
	req := ctl.Request{OutDir: output, CheckpointID: id, DiskName: disk, ResumeAfter: *resume, NoWaitForPreviousMemorySave: noWait}
	if explicit["mode"] {
		req.Mode = *mode
	}
	if explicit["drop-caches"] || memory {
		req.DropCaches = &dropCaches
	}
	if explicit["merge-ref"] || memory {
		req.MergeRef = &mergeRef
	}
	switch {
	case checkpoint && memory:
		req.Type = ctl.TypeCheckpointSnapshotRequest
	case checkpoint:
		req.Type = ctl.TypeCheckpointExportRequest
	case memory:
		req.Type = ctl.TypeSnapshotRequest
	default:
		req.Type = ctl.TypeExportRequest
	}
	if !memory && explicit["no-wait-for-previous-memory-save"] {
		return bad(errors.New("memory-save options require --snapshot=true"))
	}
	if err := ctl.ValidateCaptureRequest(req); err != nil {
		return bad(err)
	}
	if stateDir != "" || runID != "" {
		if stateDir == "" || runID == "" || *sandboxID != "" || *pathID != "" {
			return bad(errors.New("ended export requires state-dir and run-id, without a running instance selector"))
		}
		for _, name := range []string{"resume", "run-root", "timeout"} {
			if explicit[name] {
				return bad(fmt.Errorf("ended export does not accept --%s", name))
			}
		}
		return exportEndedState(stateDir, runID, disk, output, *mode, manifestPath, locations, *jsonOutput)
	}
	if explicit["manifest-config"] || explicit["ref-location"] {
		return bad(errors.New("running capture uses the Runtime's storage and reference bindings"))
	}
	target, err := resolveTargetPathID(*sandboxID, *pathID)
	if err != nil {
		return bad(err)
	}
	if checkpoint && memory {
		req.HostRetirement, err = ctl.ParseHostRetirement(os.Getenv(ctl.HostRetirementEnvironment))
		if err != nil {
			return bad(err)
		}
	}
	if !checkpoint {
		req.OutDir, err = filepath.Abs(req.OutDir)
		if err != nil {
			return bad(err)
		}
	}
	if *runRoot == "" {
		*runRoot = os.Getenv("SANDBOX_RUN_ROOT")
	}
	if *runRoot == "" {
		*runRoot = "/run/sandbox"
	}
	socket := filepath.Join(*runRoot, target, "ctl.sock")
	conn, err := net.DialTimeout("unix", socket, 5*time.Second)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", operation, err)
		return 1
	}
	defer conn.Close()
	if *timeout > 0 {
		_ = conn.SetDeadline(time.Now().Add(time.Duration(*timeout) * time.Second))
	}
	if err = ctl.WriteMessage(conn, &req); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	var response ctl.Response
	if err = ctl.ReadMessage(conn, &response); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if response.Type == ctl.TypeError {
		fmt.Fprintf(os.Stderr, "%s: %s\n", operation, response.Msg)
		if response.Code == layerlimit.RejectedCode {
			return layerlimit.RejectedExitCode
		}
		if response.Code == layerlimit.Code {
			return layerlimit.ExitCode
		}
		if response.Code == ctl.CaptureRejectedCode {
			return 79
		}
		if response.Code == ctl.CheckpointUnsupportedCode {
			return 78
		}
		return 1
	}
	if response.CheckpointID != req.CheckpointID {
		fmt.Fprintln(os.Stderr, "capture: runtime returned a different checkpoint ID")
		return 1
	}
	if disk != "" {
		if response.Type != ctl.TypeExportDone {
			fmt.Fprintln(os.Stderr, "capture: unexpected disk response")
			return 1
		}
		if checkpoint {
			if response.DiskCheckpointPath == "" {
				fmt.Fprintln(os.Stderr, "missing disk checkpoint result")
				return 1
			}
			if *jsonOutput {
				err = json.NewEncoder(os.Stdout).Encode(struct {
					CheckpointID string `json:"checkpointId"`
					Source       string `json:"source"`
				}{response.CheckpointID, response.DiskCheckpointPath})
			} else {
				_, err = fmt.Fprintln(os.Stdout, response.DiskCheckpointPath)
			}
		} else {
			data, readErr := readDiskDescriptor(response.DiskPath)
			if readErr != nil {
				fmt.Fprintln(os.Stderr, readErr)
				return 1
			}
			if _, err = config.ParseCapturedDisk(data, filepath.Dir(response.DiskPath)); err == nil {
				_, err = fmt.Fprintln(os.Stdout, string(data))
			}
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return 0
	}
	role := artifact.RoleSandbox
	if memory {
		role = artifact.RoleSnapshot
		if warning := snapshotDropCachesWarning(dropCaches, response.DropCachesResult); warning != "" {
			fmt.Fprintln(os.Stderr, warning)
		}
	}
	if *jsonOutput {
		fmt.Fprintf(os.Stderr, "capture: pause_ms=%d dump_ms=%d memory_resident=%d frozen_ms=%d\n", response.WallclockPauseMs, response.WallclockDumpMs, response.MemoryResident, response.WallclockFrozenMs)
		return printCaptureJSON(response, role)
	}
	response = captureHumanResponse(response)
	if memory {
		fmt.Printf("%s done: memory_size=%d resident=%d pause_ms=%d dump_ms=%d\n", operation, response.MemorySize, response.MemoryResident, response.WallclockPauseMs, response.WallclockDumpMs)
	} else {
		fmt.Printf("%s done: pause_ms=%d dump_ms=%d\n", operation, response.WallclockPauseMs, response.WallclockDumpMs)
	}
	if memory && response.SnapshotPath != "" {
		fmt.Println("  Snapshot S:", response.SnapshotPath)
	}
	if response.SandboxPath != "" {
		if memory {
			fmt.Println("  Sandbox E: ", response.SandboxPath)
		} else {
			fmt.Println("  Sandbox E:", response.SandboxPath)
		}
	}
	if !memory && response.SandboxRef != "" {
		fmt.Printf("  ref:       %s\n", response.SandboxRef)
	}
	return 0
}
