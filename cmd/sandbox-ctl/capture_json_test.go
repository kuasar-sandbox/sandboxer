package main

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

func TestCaptureJSONUsesOnlyActualRuntimePair(t *testing.T) {
	for _, command := range []string{"snapshot", "export"} {
		for _, mode := range []string{"local", "bundle"} {
			for _, resume := range []bool{false, true} {
				for _, jsonOutput := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/%s/resume=%t/json=%t", command, mode, resume, jsonOutput), func(t *testing.T) {
						wantReport := command == "export" && mode == "upload" && jsonOutput
						dir, err := os.MkdirTemp("", "capture-json-")
						if err != nil {
							t.Fatal(err)
						}
						defer os.RemoveAll(dir)
						run := filepath.Join(dir, "sid")
						if err := os.Mkdir(run, 0700); err != nil {
							t.Fatal(err)
						}
						response := ctl.Response{Type: ctl.TypeSnapshotDone,
							SnapshotRef:  "file:///unavailable/private/unrelated.snapshot@digest:" + strings.Repeat("1", 64),
							SandboxRef:   "file:///unavailable/another/actual.sandbox@hmac:" + strings.Repeat("2", 64),
							SnapshotPath: "/unavailable/sid.snapshot", SandboxPath: "/unavailable/sid.sandbox"}
						if mode == "bundle" {
							response.SnapshotRef = "file:///unavailable/shared.bundle@manifest:" + strings.Repeat("3", 64)
							response.SandboxRef = "file:///unavailable/shared.bundle@manifest:" + strings.Repeat("4", 64)
						} else if mode == "upload" {
							response.SnapshotManifestKey = strings.Repeat("5", 64)
							response.SandboxManifestKey = strings.Repeat("6", 64)
							response.SnapshotRef = "manifest://" + response.SnapshotManifestKey
							response.SandboxRef = "manifest://" + response.SandboxManifestKey
						}
						role := artifact.RoleSnapshot
						if command == "export" {
							response.Type = ctl.TypeExportDone
							role = artifact.RoleSandbox
						}
						if wantReport {
							response.ExportReferences = &ctl.ExportReferences{
								SandboxRefs: []string{response.SandboxRef, "manifest://" + strings.Repeat("7", 64)},
								RemovedRefs: []string{},
							}
						}
						listener, err := net.Listen("unix", filepath.Join(run, "ctl.sock"))
						if err != nil {
							t.Fatal(err)
						}
						defer listener.Close()
						received := make(chan ctl.Request, 1)
						done := make(chan error, 1)
						go func() {
							c, e := listener.Accept()
							if e != nil {
								done <- e
								return
							}
							defer c.Close()
							var req ctl.Request
							if e = ctl.ReadMessage(c, &req); e == nil {
								received <- req
								if wantReport {
									e = ctl.WriteExportReportResponse(c, response)
								} else {
									e = ctl.WriteMessage(c, &response)
								}
							}
							done <- e
						}()
						args := []string{"--sandbox-id", "sid", "--run-root", dir, fmt.Sprintf("--resume=%t", resume)}
						if jsonOutput {
							args = append(args, "--json")
						}
						if mode == "upload" {
							args = append(args, "--upload")
						} else {
							args = append(args, "--output", filepath.Join(dir, "out"), "--mode", mode)
						}
						var code int
						out := capturePairStdout(t, func() {
							if command == "snapshot" {
								code = snapshotCmd(args)
							} else {
								code = exportCmd(args)
							}
						})
						if err := <-done; err != nil {
							t.Fatal(err)
						}
						if code != 0 {
							t.Fatalf("exit=%d stdout=%s", code, out)
						}
						req := <-received
						if req.ResumeAfter != resume {
							t.Fatalf("request=%+v", req)
						}
						if (req.Type == ctl.TypeExportReportRequest) != wantReport {
							t.Fatalf("report request escaped upload JSON scope: %+v", req)
						}
						if !jsonOutput {
							var want string
							if command == "snapshot" {
								want = "snapshot done: memory_size=0 resident=0 pause_ms=0 dump_ms=0\n"
								if mode == "local" {
									want += "  Snapshot S: " + response.SnapshotPath + "\n  Sandbox E:  " + response.SandboxPath + "\n"
								}
								if mode == "upload" {
									want = response.SnapshotManifestKey + "\n"
								}
							} else {
								want = "export done: pause_ms=0 dump_ms=0\n"
								if mode == "local" {
									want += "  Sandbox E: " + response.SandboxPath + "\n  ref:       " + response.SandboxRef + "\n"
								}
								if mode == "bundle" {
									want += "  ref:       manifest://" + strings.Repeat("4", 64) + "\n"
								}
								if mode == "upload" {
									want = response.SandboxManifestKey + "\n"
								}
							}
							if string(out) != want {
								t.Fatalf("default stdout=%q want=%q", out, want)
							}
							return
						}
						decode := artifact.DecodeCaptureReport
						if wantReport {
							decode = artifact.DecodePublishReport
						}
						result, err := decode(out, role)
						if err != nil {
							t.Fatal(err)
						}
						wantE, _ := artifact.PublicRef(response.SandboxRef)
						wantS := ""
						if command == "snapshot" {
							wantS, _ = artifact.PublicRef(response.SnapshotRef)
						}
						if result.SandboxRef != wantE || result.SnapshotRef != wantS || result.RemovedRefs == nil || len(result.RemovedRefs) != 0 {
							t.Fatalf("result=%+v", result)
						}
						if wantReport && (!result.Refs || len(result.SandboxRefs) != 2) {
							t.Fatalf("incomplete upload report: %+v", result)
						}
						if !wantReport && bytes.Contains(out, []byte(`"refs"`)) {
							t.Fatalf("new fields changed a legacy capture: %s", out)
						}
						if bytes.Contains(out, []byte("unavailable")) {
							t.Fatalf("directory leak: %s", out)
						}
					})
				}
			}
		}
	}

}

func TestCaptureJSONRejectsTornOrWrongResponse(t *testing.T) {
	good := ctl.Response{Type: ctl.TypeSnapshotDone, SnapshotRef: "manifest://" + strings.Repeat("a", 64), SandboxRef: "manifest://" + strings.Repeat("b", 64)}
	for _, response := range []ctl.Response{
		{Type: good.Type, SnapshotRef: good.SnapshotRef},
		{Type: good.Type, SandboxRef: good.SandboxRef},
		{Type: ctl.TypeExportDone, SnapshotRef: good.SnapshotRef, SandboxRef: good.SandboxRef},
		{Type: good.Type, SnapshotRef: good.SnapshotRef, SandboxRef: "file://unidentified.sandbox"},
	} {
		code := 0
		out := capturePairStdout(t, func() { code = printCaptureJSON(response, artifact.RoleSnapshot) })
		if code == 0 || len(out) != 0 {
			t.Fatalf("torn capture returned success: code=%d out=%s", code, out)
		}
	}
}

func TestCaptureRejectsRemovedOptionsBeforeRuntimeIO(t *testing.T) {
	for _, command := range []string{"snapshot", "export"} {
		for _, option := range []string{"--upload=false", "--checkpoint=old", "--no-wait-for-previous-memory-save=false"} {
			t.Run(command+"/"+option, func(t *testing.T) {
				output := filepath.Join(t.TempDir(), "untouched")
				args := []string{"--path-id", "missing", "--run-root", "/missing", "--output", output, option}
				rc, stdout, _ := captureInfoOutput(t, func() int {
					if command == "snapshot" {
						return snapshotCmd(args)
					}
					return exportCmd(args)
				})
				if rc != 2 || stdout != "" {
					t.Fatalf("rc=%d stdout=%q", rc, stdout)
				}
				if _, err := os.Stat(output); !os.IsNotExist(err) {
					t.Fatal("invalid command created output")
				}
			})
		}
	}
}

func capturePairStdout(t *testing.T, call func()) []byte {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdout
	os.Stdout = w
	defer func() { os.Stdout = old }()
	call()
	w.Close()
	out, err := io.ReadAll(r)
	r.Close()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestCheckpointRejectsModeBeforeRuntimeIO(t *testing.T) {
	for _, memory := range []string{"true", "false"} {
		for _, mode := range []string{"local", "bundle", ""} {
			rc, stdout, stderr := captureInfoOutput(t, func() int {
				return checkpointCmd([]string{"create", "--checkpoint", "cp", "--snapshot=" + memory, "--path-id", "missing", "--run-root", t.TempDir(), "--mode=" + mode})
			})
			if rc != 2 || stdout != "" || !strings.Contains(stderr, "checkpoint create does not accept mode") {
				t.Fatalf("memory %s mode %q: %d %q %q", memory, mode, rc, stdout, stderr)
			}
		}
	}
}

func TestExplicitEmptyDiskCannotSelectWholeSandbox(t *testing.T) {
	for _, tc := range []struct {
		command string
		args    []string
	}{
		{"publish", []string{"--disk=", "--skip-verify-ref=false", "missing.sandbox"}},
		{"export", []string{"--path-id", "unused", "--disk=", "--output", "/unused"}},
		{"checkpoint create", []string{"--path-id", "unused", "--checkpoint", "id", "--snapshot=true", "--disk="}},
		{"checkpoint create", []string{"--path-id", "unused", "--checkpoint", "id", "--disk", "work", "--mode="}},
	} {
		code, out, errlog := captureInfoOutput(t, func() int {
			if tc.command == "publish" {
				return publishCmd(tc.args)
			}
			return captureCommand(tc.command, tc.args)
		})
		if code != 2 || out != "" {
			t.Fatalf("%s %v: exit %d, stdout %q, stderr %q", tc.command, tc.args, code, out, errlog)
		}
	}
}

func TestManagedCaptureReportCarriesMatchingCheckpointID(t *testing.T) {
	for _, role := range []artifact.LogicalRole{artifact.RoleSandbox, artifact.RoleSnapshot} {
		r := ctl.Response{Type: ctl.TypeExportDone, CheckpointID: "cp", SandboxRef: "file://e.sandbox@digest:" + strings.Repeat("a", 64)}
		if role == artifact.RoleSnapshot {
			r.Type = ctl.TypeSnapshotDone
			r.SnapshotRef = "file://s.snapshot@digest:" + strings.Repeat("b", 64)
		}
		code, raw, errlog := captureInfoOutput(t, func() int { return printCaptureJSON(r, role) })
		if code != 0 {
			t.Fatalf("write: %s", errlog)
		}
		report, err := artifact.DecodeCheckpointCaptureReport([]byte(raw), role, "cp")
		if err != nil || report.SandboxRef != r.SandboxRef || report.SnapshotRef != r.SnapshotRef || report.RemovedRefs == nil {
			t.Fatalf("managed report %s: %+v %v", raw, report, err)
		}
		if _, err := artifact.DecodeCheckpointCaptureReport([]byte(raw), role, "other"); err == nil {
			t.Fatal("accepted another checkpoint")
		}
		if _, err := artifact.DecodeCaptureReport([]byte(raw), role); err == nil {
			t.Fatal("ordinary capture accepted managed report")
		}
	}
}

func TestCheckpointCreateRejectsUnmatchedOwnerResult(t *testing.T) {
	dir, err := os.MkdirTemp("", "ctl-cp-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	if err := os.Mkdir(filepath.Join(dir, "owner"), 0700); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("unix", filepath.Join(dir, "owner", "ctl.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	done := make(chan error, 1)
	go func() {
		c, err := l.Accept()
		if err != nil {
			done <- err
			return
		}
		defer c.Close()
		var req ctl.Request
		if err = ctl.ReadMessage(c, &req); err == nil {
			err = ctl.WriteMessage(c, ctl.Response{Type: ctl.TypeExportDone, CheckpointID: "another", DiskCheckpointPath: "/other/selected.disk-checkpoint"})
		}
		done <- err
	}()
	code, stdout, stderr := captureInfoOutput(t, func() int {
		return captureCommand("checkpoint create", []string{"--run-root", dir, "--path-id", "owner", "--disk", "data", "--checkpoint", "expected", "--json"})
	})
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if code != 1 || stdout != "" || !strings.Contains(stderr, "checkpoint ID") {
		t.Fatalf("mismatched result: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
}
