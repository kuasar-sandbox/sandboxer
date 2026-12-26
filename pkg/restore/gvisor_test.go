package restore

import (
	"bytes"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

func TestSentryResourceDomain(t *testing.T) {
	cfg := new(config.SandboxConfig)
	cfg.Resources.Capacity = config.CapacityConfig{CPU: 2, Memory: "512MiB"}
	root := &snapshotfile.Root{
		ConfigJSON: []byte(`{"abi":"kuasar-sentry-v1","arch":"amd64","memory_file_bytes":1073741824,"build":"test","control_id":"1234567890abcdef1234567890abcdef","cpus":2,"capacity_bytes":536870912,"budget":268435456}`),
		Memory:     &restoreCloseTrackingStream{Source: sparse.Dense(bytes.NewReader(nil), 1<<30)},
	}
	info, size, err := inspectSentry(cfg, root, "test")
	if err != nil || size != 1<<30 || info.Capacity != 512<<20 || info.Budget != 256<<20 {
		t.Fatal(info, size, err)
	}
	if _, _, err := inspectSentry(cfg, root, "other"); err == nil {
		t.Fatal("accepted another Sentry build")
	}
	cfg.Resources.Capacity.CPU++
	if _, _, err := inspectSentry(cfg, root, "test"); err == nil {
		t.Fatal("mismatched CPU count")
	}
	cfg.Resources.Capacity.CPU--
	cfg.Resources.Capacity.Memory = "1GiB"
	if _, _, err := inspectSentry(cfg, root, "test"); err == nil {
		t.Fatal("confused logical MemoryFile with sandbox capacity")
	}
	cfg.Resources.Capacity.Memory = "512MiB"
	root.Memory = &restoreCloseTrackingStream{Source: sparse.Dense(bytes.NewReader(nil), 512<<20)}
	if _, _, err := inspectSentry(cfg, root, "test"); err == nil {
		t.Fatal("wrong MemoryFile size")
	}
}
