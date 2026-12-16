package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

func TestLivePublishOptionalValueAndValidation(t *testing.T) {
	var option optionalLiveFlag
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.Var(&option, "live", "")
	if err := fs.Parse([]string{"--live", "frozen.sandbox"}); err != nil || !option.enabled || option.value != "" || fs.Arg(0) != "frozen.sandbox" {
		t.Fatal(option, fs.Args(), err)
	}
	for _, args := range [][]string{
		{"--live=dry-run", "--mode=local", "absent"},
		{"--live=dry-run", "--timeout=0s", "absent"},
		{"--live=fd:3", "--max-sessions=10", "absent"},
		{"--live=uds:/tmp/a", "--max-sessions=0", "absent"},
		{"--live=uds:/tmp/a", "--session-timeout=-1s", "absent"},
		{"--live", "--output=/tmp/a", "absent"},
		{"--live", "--from=absent", "--config=absent"},
		{"--live=", "absent"},
		{"--live=bad", "absent"},
		{"--timeout=1s", "absent"},
	} {
		code, out, log := captureInfoOutput(t, func() int { return publishCmd(args) })
		if code != 2 || out != "" || log == "" {
			t.Fatalf("%v: %d %q %q", args, code, out, log)
		}
	}
}

func TestLivePublishRemoteOnlyDoesNotBindEndpoint(t *testing.T) {
	ctx := context.Background()
	storage, err := artifact.NewProcessStorage(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	size := int64(4096)
	disk := artifact.DiskV1{Kind: "disk", Version: 1, Size: &size, Base: "manifest://" + strings.Repeat("a", 64)}
	path := filepath.Join(t.TempDir(), "occupied")
	if err := os.WriteFile(path, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	err = runLivePublish(ctx, storage, artifact.FrozenPublishSource{Disk: &disk}, nil, artifact.RewriteOptions{}, "uds:"+path, live.ServiceOptions{MaxSessions: 10}, true, &output, io.Discard, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), `"live":false`) || strings.Contains(output.String(), "liveRefs") {
		t.Fatal(output.String())
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "keep" {
		t.Fatal("no-service path touched endpoint", err)
	}
}

type failedLiveReady struct{}

func (failedLiveReady) Write([]byte) (int, error) { return 0, errors.New("ready write failed") }

func TestLivePublishReadyFailureReleasesSocketAndPins(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	sink := snapshot.NewFileSink(dir, "input", nil, false, nil)
	ref, path, err := sink.AbsorbOverlay(ctx, bytes.NewReader(bytes.Repeat([]byte{1}, 4096)), nil)
	if err != nil {
		t.Fatal(err)
	}
	sink.Close()
	key := [32]byte{4}
	storage, err := artifact.NewProcessStorageWithCustomerKey(nil, func() ([32]byte, error) { return key, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	size := int64(4096)
	disk := artifact.DiskV1{Kind: "disk", Version: 1, Size: &size, Base: ref}
	socket := filepath.Join(dir, "live.sock")
	err = runLivePublish(ctx, storage, artifact.FrozenPublishSource{Disk: &disk, Directory: dir}, nil, artifact.RewriteOptions{}, "uds:"+socket, live.ServiceOptions{MaxSessions: 10}, true, failedLiveReady{}, io.Discard, nil)
	if err == nil || !strings.Contains(err.Error(), "ready write failed") {
		t.Fatal(err)
	}
	if _, err := os.Lstat(socket); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("listener leaked", err)
	}
	file, err := os.OpenFile(path, os.O_WRONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal("source pin leaked", err)
	}
	file.Close()
}

func TestRunLiveFromDataDiskOnly(t *testing.T) {
	cfg := &config.SandboxConfig{}
	cfg.Boot.Disks = []config.DiskConfig{{Disk: &config.DiskV1{Base: "file://disk.img"}}}
	if needsRunLive(cfg, "file://root.img") {
		t.Fatal("ordinary IMG should not need a Live owner")
	}
	cfg.Boot.Disks[0].Disk.BaseFromRefs = []string{"live://disk"}
	if !needsRunLive(cfg, "file://root.img") {
		t.Fatal("ignored nested Live disk")
	}
}

func TestRunLivePrestartedRequiresExactCheckpointOwner(t *testing.T) {
	for _, args := range [][]string{
		{"--live-prestarted", "--sandbox-id", "s"},
		{"--live-prestarted", "--enable-checkpoint"},
		{"--live-prestarted", "--enable-checkpoint", "--sandbox-id", "s", "--live-from", "tcp:127.0.0.1:1"},
	} {
		if code := runCmd(args); code != 2 {
			t.Fatalf("%v: %d", args, code)
		}
	}
}
