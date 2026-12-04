package snapshot

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

type finalCheckSink struct {
	checkpointSink
	afterClose func()
}

func (s *finalCheckSink) Close() error {
	err := s.checkpointSink.Close()
	s.afterClose()
	return err
}

func TestNamedCaptureFinalCheckError(t *testing.T) {
	for _, resumeAfter := range []bool{false, true} {
		mode := "destroy"
		if resumeAfter {
			mode = "resume"
		}
		for _, failure := range []string{"context", "disk"} {
			t.Run(mode+"/"+failure, func(t *testing.T) {
				sock := filepath.Join(t.TempDir(), "ch.sock")
				ln, err := net.Listen("unix", sock)
				if err != nil {
					t.Fatal(err)
				}
				var resumes atomic.Int32
				srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if strings.HasSuffix(r.URL.Path, "/vm.resume") {
						resumes.Add(1)
					}
					w.WriteHeader(http.StatusNoContent)
				})}
				done := make(chan struct{})
				go func() { _ = srv.Serve(ln); close(done) }()
				t.Cleanup(func() { _ = srv.Close(); <-done })
				portable, err := exportTestPortable(t).Checkpointed("manifest://" + strings.Repeat("f", 64))
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancelCause(context.Background())
				defer cancel(nil)
				injected := errors.New("failure after operation-root commit")
				var diskErr error
				registered, deleted := 0, 0
				disks := make([]DiskDiff, 2)
				for i := range disks {
					disks[i] = DiskDiff{
						DiffID: strings.Repeat(string(rune('a'+i)), 32),
						SnapshotView: func() (io.ReadSeeker, []sparse.Extent, error) {
							t.Error("named capture scanned payload")
							return nil, nil, errors.New("unexpected payload read")
						},
						Checkpoint:       func(context.Context, string) error { registered++; return nil },
						WaitMaterialized: func(context.Context) error { return nil },
						DeleteCheckpoint: func(context.Context, string) error { deleted++; return nil },
						CheckError:       func() error { return diskErr },
					}
				}
				sink := &finalCheckSink{}
				sink.afterClose = func() {
					if !sink.committed {
						t.Error("failure injected before commit")
					}
					if failure == "context" {
						cancel(injected)
					} else {
						diskErr = injected
					}
				}
				out, err := Export(ctx, ExportSources{
					CheckpointID: "stable", SandboxID: "sid", APISock: sock, CHApiDeadline: time.Second,
					PortableConfig: portable, Diffs: disks, Quiescer: &recordingQuiescer{},
				}, sink, resumeAfter)
				if !errors.Is(err, injected) || !errors.Is(err, ErrCaptureCommitted) {
					t.Errorf("final check lost committed status: %v", err)
				}
				if out == nil || !out.Committed || out.SandboxRef == "" {
					t.Errorf("final check lost committed output: %+v", out)
				}
				wantResumes := int32(0)
				if resumeAfter {
					wantResumes = 1
				}
				if resumes.Load() != wantResumes || registered != 2 || deleted != 0 || sink.closes != 1 {
					t.Fatalf("resume=%d want=%d registered=%d deleted=%d closes=%d",
						resumes.Load(), wantResumes, registered, deleted, sink.closes)
				}
			})
		}
	}
}
