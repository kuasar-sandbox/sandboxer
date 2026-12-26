package restore

import (
	"context"
	"errors"
	"fmt"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/internal/gvisorstate"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandbox"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

// The Sentry allocates MemoryFile in GiB chunks. Its logical address space
// and the OCI resource ceiling are separate even for a single-layer S.
func inspectSentry(cfg *config.SandboxConfig, root *snapshotfile.Root, build string) (gvisorstate.Info, uint64, error) {
	info, size, err := gvisorstate.Inspect(root.ConfigJSON, build)
	if err != nil {
		return gvisorstate.Info{}, 0, err
	}
	capacity, err := cfg.CapacityMemoryBytes()
	if err != nil {
		return gvisorstate.Info{}, 0, err
	}
	if info.CPUs != cfg.Resources.Capacity.CPU || info.Capacity != capacity {
		return gvisorstate.Info{}, 0, fmt.Errorf("gvisor: checkpoint resource mismatch: S has %d CPUs and %d bytes, E has %d CPUs and %d bytes", info.CPUs, info.Capacity, cfg.Resources.Capacity.CPU, capacity)
	}
	if size != root.Memory.Size() {
		return gvisorstate.Info{}, 0, fmt.Errorf("gvisor: memory source size %d differs from MemoryFile size %d", root.Memory.Size(), size)
	}
	return info, size, nil
}

type sentryMemory struct {
	ctx    context.Context
	stream fetch.Stream
}

func (m sentryMemory) Size() uint64 { return m.stream.Size() }
func (m sentryMemory) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("gvisor: negative MemoryFile offset")
	}
	return m.stream.ReadAt(m.ctx, p, uint64(off))
}

func openSentryImages(ctx context.Context, root *snapshotfile.Root, build string, layers fetch.Stream) (*gvisorstate.Images, error) {
	images, err := gvisorstate.Open(root.ConfigJSON, root.StateJSON, build, sentryMemory{sandbox.VMLifecycleContext(ctx), layers})
	if err != nil {
		return nil, err
	}
	if err := images.CheckCoverage(ctx, layers); err != nil {
		return nil, err
	}
	return images, nil
}

func validateSentryParent(ctx context.Context, root *snapshotfile.Root, expected *gvisorstate.Info) error {
	if expected == nil {
		return errors.New("gvisor: missing root checkpoint identity")
	}
	// Check this parent in isolation. It may itself contain holes that only
	// the complete ordered chain can resolve, so defer coverage to the root.
	images, err := gvisorstate.Open(root.ConfigJSON, root.StateJSON, expected.Build, sentryMemory{ctx, root.Memory})
	if err != nil {
		return err
	}
	info := images.Info
	if info.Capacity != expected.Capacity || info.CPUs != expected.CPUs || info.ControlID != expected.ControlID {
		return errors.New("gvisor: incompatible parent resources or control session")
	}
	return nil
}
