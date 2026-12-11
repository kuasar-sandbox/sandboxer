package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/fwd"
	"github.com/kuasar-sandbox/sandboxer/pkg/guestlink"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
)

// EOF on either side of CONNECT/OK has different consequences. Only the
// second peer has seen the quiesce frame and may have stopped guest tasks.
func closeCaptureChannel(t *testing.T, path string, readFrame bool) <-chan error {
	t.Helper()
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	done := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(5 * time.Second))
		line := make([]byte, len(proto.HostConnectLine))
		if _, err = io.ReadFull(c, line); err != nil || !bytes.Equal(line, proto.HostConnectLine) {
			done <- fmt.Errorf("CONNECT %q: %v", line, err)
			return
		}
		if readFrame {
			if _, err = c.Write([]byte("OK 1\n")); err != nil {
				done <- err
				return
			}
			msg, err := proto.ReadMessage(c)
			if err != nil || msg.Type != proto.TypeQuiesce {
				done <- fmt.Errorf("quiesce %v: %v", msg, err)
				return
			}
		}
		done <- nil
	}()
	return done
}

func TestCaptureQuiesceBoundary(t *testing.T) {
	for _, kind := range []string{"disk", "memory"} {
		for _, tc := range []struct {
			name, match      string
			sent, failAttach bool
		}{
			{"pinger", "drain pinger", false, true},
			{"dial", "dial", false, true},
			{"connect-eof", "drain OK line", false, true},
			{"reply-eof", "read response", true, false},
			{"copy-reply-eof", "read response", true, false},
			{"reply-eof-unrecoverable", "read response", true, true},
		} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				dir, err := os.MkdirTemp("", "quiesce-")
				if err != nil {
					t.Fatal(err)
				}
				defer os.RemoveAll(dir)
				var done <-chan error
				if tc.name != "dial" && tc.name != "pinger" {
					done = closeCaptureChannel(t, filepath.Join(dir, "vsock.sock"), tc.sent)
				}
				exited := make(chan struct{})
				sock, requests := serveLifecycleCH(t, dir, func(path string) int {
					if path == "/api/v1/vmm.shutdown" {
						close(exited)
					}
					return http.StatusNoContent
				})
				f := NewForwarder("", discardLogf)
				existing, peer := net.Pipe()
				defer existing.Close()
				defer peer.Close()
				execCtx, ok := f.beginExec(context.Background(), existing)
				if !ok {
					t.Fatal("exec not admitted")
				}
				go func() { <-execCtx.Done(); f.endExec(existing) }()
				defer f.endExec(existing)
				portable := snapshotTestPortable(t)
				portable.Boot.Root = config.PortableRootConfig{Base: "self"}
				attempts := 0
				h := &SnapshotHandler{
					SandboxID: "sid", RunDir: dir, CHSock: sock, Forwarder: f, Logf: discardLogf,
					Cfg: &config.SandboxConfig{}, PortableConfig: portable,
					EnableCheckpoint: true, CheckpointDir: filepath.Join(dir, "checkpoint"),
					CurrentRun: &artifact.CurrentRun{SandboxID: "sid", InstanceID: "instance", RunID: "run"},
					runtime:    &Runtime{state: runtimeRunning},
					Reattach: func() error {
						attempts++
						if tc.failAttach {
							return errors.New("reattach failed")
						}
						return nil
					},
					Disks: []SnapDiskRef{{
						DiffID: "disk", DiffPath: filepath.Join(dir, "diff"), Size: 4096,
						Checkpoint:       func(context.Context, string) error { t.Fatal("unexpected checkpoint"); return nil },
						DeleteCheckpoint: func(context.Context, string) error { t.Fatal("unexpected checkpoint deletion"); return nil },
						WaitMaterialized: func(context.Context) error { t.Fatal("unexpected checkpoint wait"); return nil },
						SnapshotView:     func() (io.ReadSeeker, []sparse.Extent, error) { return bytes.NewReader(make([]byte, 4096)), nil, nil },
					}},
				}
				if err = os.Mkdir(h.CheckpointDir, 0700); err != nil {
					t.Fatal(err)
				}
				opCtx := context.Background()
				if tc.name == "pinger" {
					// Keep a real ping waiting for CH's OK. Cancel capture
					// once PauseContext is joining the admitted probe.
					path := filepath.Join(dir, "vsock.sock")
					ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
					if err != nil {
						t.Fatal(err)
					}
					defer ln.Close()
					_ = ln.SetDeadline(time.Now().Add(4 * time.Second))
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					opCtx = ctx
					h.Pinger = &guestlink.Pinger{
						Cfg:    guestlink.PingerConfig{Interval: time.Hour, Timeout: time.Minute},
						Client: &guestlink.HostClient{BasePath: path},
						Logf: func(string, ...any) {
							if !f.ExecAllowed() {
								cancel()
							}
						},
					}
					h.Pinger.Start(context.Background())
					defer h.Pinger.Stop()
					c, err := ln.Accept()
					if err != nil {
						t.Fatal(err)
					}
					defer c.Close()
				}
				req := ctl.Request{Type: ctl.TypeCheckpointExportRequest, CheckpointID: "cp1"}
				if kind == "memory" {
					req.Type = ctl.TypeCheckpointSnapshotRequest
					req.HostRetirement = &ctl.HostRetirementPermit{
						Version: ctl.HostRetirementVersion, SandboxID: "sid",
						InstanceID: "instance", RunID: "run", CheckpointID: "cp1", OperationID: "cp1",
					}
					h.Memfd, err = memory.Create("quiesce", 4096)
					if err != nil {
						t.Fatal(err)
					}
					defer h.Memfd.Close()
				}
				capture := h.handleExportContext
				if kind == "memory" {
					capture = h.handleContext
				}
				queryID := req.CheckpointID
				if tc.name == "copy-reply-eof" {
					// Exit 78 leaves a valid result for the first ID only. The
					// subsequent copy must never reuse that result or its permit.
					h.EnableCheckpoint = false
					req.CaptureAttemptID = "copy"
					if _, e := capture(opCtx, req, "", exited); !errors.Is(e, ctl.ErrCheckpointUnsupported) {
						t.Fatalf("expected unsupported checkpoint, got %v", e)
					}
					checkRuntimeOutcome(t, h, "cp1", ctl.RuntimeUnchanged)
					checkRuntimeOutcome(t, h, "copy", ctl.RuntimeUnknown)
					queryID = req.CaptureAttemptID
					req = ctl.Request{Type: ctl.TypeExportRequest, CaptureAttemptID: queryID, OutDir: t.TempDir()}
					if kind == "memory" {
						req.Type = ctl.TypeSnapshotRequest
					}
				}
				resp, err := capture(opCtx, req, "", exited)
				if resp.NoCheckpointFallback != tc.sent {
					t.Fatalf("sent=%t no fallback=%t", tc.sent, resp.NoCheckpointFallback)
				}
				if err == nil || !strings.Contains(err.Error(), tc.match) {
					t.Fatalf("capture: %v", err)
				}
				if done != nil {
					if e := waitLifecycleResult(t, done); e != nil {
						t.Fatal(e)
					}
				}
				wantAttach := 0
				if tc.sent {
					wantAttach = 1
				}
				if tc.name != "pinger" && guestlink.QuiesceNotSent(err) == tc.sent {
					t.Fatalf("unexpected dispatch classification: %v", err)
				}
				if (execCtx.Err() != nil) != tc.sent || attempts != wantAttach {
					t.Fatalf("capture=%v old exec=%v attach=%d", err, execCtx.Err(), attempts)
				}
				terminal := tc.sent && tc.failAttach
				if isTerminalCaptureError(err) != terminal || f.ExecAllowed() == terminal {
					t.Fatalf("terminal=%v exec allowed=%v: %v", isTerminalCaptureError(err), f.ExecAllowed(), err)
				}
				want := ctl.RuntimeUnchanged
				if terminal {
					want = ctl.RuntimeTerminating
				} else if tc.sent {
					want = ctl.RuntimeRecovered
				}
				checkRuntimeOutcome(t, h, queryID, want)
				if req.CaptureAttemptID != "" {
					checkRuntimeOutcome(t, h, "cp1", ctl.RuntimeUnknown)
				}
				wantCH := ""
				if terminal {
					wantCH = "/api/v1/vmm.shutdown"
				}
				if got := strings.Join(requests(), ","); got != wantCH {
					t.Fatalf("CH requests %q", got)
				}
			})
		}
	}
}

func TestCaptureQuiesceRetryClearsRecovery(t *testing.T) {
	// A synchronous retry after a frozen-memory geometry failure shares
	// one gate. The first recovery cannot prove a second dispatched quiesce.
	path := filepath.Join(t.TempDir(), "vsock.sock")
	client := &guestlink.HostClient{BasePath: path, Logf: discardLogf}
	attempt := captureAttempt{outcome: ctl.RuntimeRecovered}
	for _, dispatched := range []bool{false, true} {
		var done <-chan error
		want := ctl.RuntimeRecovered
		if dispatched {
			done = closeCaptureChannel(t, path, true)
			want = ctl.RuntimeUnknown
		}
		_, recoverGuest, err := attempt.quiesceForCapture(context.Background(), client, true, nil)
		if err == nil || recoverGuest != dispatched || attempt.outcome != want {
			t.Fatalf("dispatched=%t recovery=%t outcome=%s err=%v", dispatched, recoverGuest, attempt.outcome, err)
		}
		if dispatched {
			if e := waitLifecycleResult(t, done); e != nil {
				t.Fatal(e)
			}
		}
	}
}

// A previously admitted connection can still finish its handshake during
// Pause. Once Drain seals registration a late relay must close itself.
func TestForwarderAdmissionAcrossPause(t *testing.T) {
	f := NewForwarder("", discardLogf)
	guest, other := net.Pipe()
	defer guest.Close()
	defer other.Close()
	local, peer := net.Pipe()
	defer local.Close()
	defer peer.Close()
	if !f.beginServe() {
		t.Fatal("initial admission refused")
	}
	f.Pause()
	if f.beginServe() || !f.trackPending(guest) {
		t.Fatal("lost admission boundary")
	}
	f.untrackPending(guest)
	relay := fwd.NewRelay(guest, local)
	if !f.track(relay) {
		t.Fatal("existing relay rejected")
	}
	f.Resume()
	if !f.ExecAllowed() {
		t.Fatal("admission stayed closed")
	}
	f.Pause()
	done := make(chan struct{})
	go func() { f.Drain(); close(done) }()
	_ = peer.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := peer.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("relay still open: %v", err)
	}
	f.untrack(relay)
	if f.trackPending(guest) || f.track(relay) {
		t.Fatal("late registration during drain")
	}
	f.inflight.Done()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("drain did not finish")
	}
}
