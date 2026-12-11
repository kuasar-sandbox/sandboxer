package sandbox

import (
	"errors"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"golang.org/x/sys/unix"
)

func TestRunRejectsMissingKnownFDInventoryBeforeProtocol(t *testing.T) {
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	file := os.NewFile(uintptr(pair[0]), "source")
	defer file.Close()
	peer := os.NewFile(uintptr(pair[1]), "peer")
	defer peer.Close()
	conn, err := net.FileConn(peer)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	supplied, err := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/supplied"})
	if err != nil {
		t.Fatal(err)
	}
	required, err := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/required"})
	if err != nil {
		t.Fatal(err)
	}
	storage, err := artifact.NewProcessStorageWithCustomerKey(nil, func() ([32]byte, error) { return [32]byte{1}, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	cfg := &config.SandboxConfig{}
	cfg.Boot.Root.Base = required.String()
	_, err = Run(t.Context(), RunOptions{
		Cfg: cfg, Storage: storage, SandboxID: "fd-inventory-review",
		BaseRoot: t.TempDir(), RuntimeRoot: t.TempDir(), EnableCheckpoint: true,
		LiveFrom:  []live.Input{{Endpoint: live.Endpoint{Network: "fd", FD: pair[0]}}},
		LiveFiles: map[int]*os.File{pair[0]: file}, LiveRefs: []string{supplied.String()},
	})
	if err == nil || !strings.Contains(err.Error(), "missing a required root/disk reference") {
		t.Fatalf("known root omission did not fail preflight: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	var data [1]byte
	n, err := conn.Read(data[:])
	var timeout net.Error
	if n != 0 || !errors.As(err, &timeout) || !timeout.Timeout() {
		t.Fatalf("protocol bytes consumed before validation: %d %v", n, err)
	}
}
