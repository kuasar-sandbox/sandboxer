package sandbox

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/internal/gvisorblock"
	"github.com/kuasar-sandbox/sandboxer/pkg/vhost"
)

// One bridge (and one I/O budget) per logical disk, root first. An
// overlay's immutable lower and mutable upper share the same budget.
type sentryDisks []sentryDisk
type sentryDisk struct {
	name         string
	overlay      bool
	bridge       *gvisorblock.Bridge
	lower, upper *os.File // Borrowed from bridge until close.
}

func (s *sentryDisks) open(ctx context.Context, disks []DiskBackend, cfg *config.SandboxConfig, ctl *vhost.IOController) error {
	if len(*s) != 0 || cfg == nil || len(disks) != 1+len(cfg.Boot.Disks) {
		return errors.New("gvisor: invalid disk topology")
	}
	if err := validateSentryDisks(cfg); err != nil {
		return err
	}
	var next sentryDisks
	for i, d := range disks {
		name, overlay := "", !cfg.SingleDisk()
		if i > 0 {
			data := cfg.Boot.Disks[i-1]
			name, overlay = data.Name, data.Overlay != nil
		}
		if d.Slot || d.Cow == nil || d.Overlay != overlay || overlay != (d.Reader != nil) || (i > 0 && name == "") {
			return errors.Join(fmt.Errorf("gvisor: invalid disk %d", i), next.close())
		}
		var budget *vhost.DiskIOBudget
		if ctl != nil {
			budget = ctl.NewDisk()
		}
		var b *gvisorblock.Bridge
		var err error
		if d.Overlay {
			b, err = gvisorblock.Open(ctx, d.Reader, d.Cow, budget)
		} else {
			b, err = gvisorblock.OpenWritable(ctx, d.Cow, budget)
		}
		if err != nil {
			return errors.Join(fmt.Errorf("gvisor: open disk %d: %w", i, err), next.close())
		}
		lo, up := b.Files()
		next = append(next, sentryDisk{name: name, overlay: overlay, bridge: b, lower: lo, upper: up})
	}
	*s = next
	return nil
}

// The declared shape determines the root ABI. A missing lower must not turn
// an overlay into an ext4 root. State follows the root, data follows state,
// and attachSentryQueue appends a TAP after all disk handles.
func (s sentryDisks) arguments(state *os.File, fresh uint16) ([]*os.File, []string, error) {
	if len(s) == 0 || len(s) > 1+config.MaxDataDisks || fresh>>len(s) != 0 || (state != nil && fresh != 0) {
		return nil, nil, errors.New("gvisor: invalid disk count or fresh overlay mask")
	}
	for i, d := range s {
		if d.overlay != (d.lower != nil) || d.upper == nil || (!d.overlay && fresh&(1<<i) != 0) || (i > 0 && d.name == "") {
			return nil, nil, fmt.Errorf("gvisor: invalid disk %d handles or initialization", i)
		}
	}
	files := []*os.File{s[0].upper}
	args := []string{"kuasar-mount"}
	prefix := "--"
	if state != nil {
		args = []string{"restore", "--direct-io=off", "--background=true"}
		prefix = "--kuasar-"
	}
	if s[0].overlay {
		files = []*os.File{s[0].lower, s[0].upper}
		args = append(args, prefix+"lower-fd=3")
	} else {
		args = append(args, "--kuasar-root-ext4")
	}
	args = append(args, fmt.Sprintf("%supper-fd=%d", prefix, 2+len(files)))
	if state != nil {
		args = append(args, fmt.Sprintf("--image-path=/proc/self/fd/%d", 3+len(files)))
		files = append(files, state)
	}
	var specs []string
	for _, d := range s[1:] {
		spec := hex.EncodeToString([]byte(d.name))
		if d.overlay {
			spec += fmt.Sprintf(":%d", 3+len(files))
			files = append(files, d.lower)
		}
		specs = append(specs, fmt.Sprintf("%s:%d", spec, 3+len(files)))
		files = append(files, d.upper)
	}
	if len(specs) > 0 {
		args = append(args, "--kuasar-disks="+strings.Join(specs, ","))
	}
	if fresh != 0 {
		args = append(args, fmt.Sprintf("--kuasar-fresh=%d", fresh))
	}
	seen := make(map[uintptr]bool, len(files))
	for _, f := range files {
		fd := f.Fd()
		if fd == ^uintptr(0) || seen[fd] {
			return nil, nil, errors.New("gvisor: closed or duplicate disk or state FD")
		}
		seen[fd] = true
	}
	return files, args, nil
}

// On a partial fence the owner rolls back any prepared checkpoint,
// then resumes admission on every bridge before unpausing the Sentry.
func (s sentryDisks) fence(ctx context.Context) error {
	for i, d := range s {
		if err := d.bridge.Fence(ctx); err != nil {
			return fmt.Errorf("fence disk %d: %w", i, err)
		}
	}
	return nil
}

func (s sentryDisks) resume() (err error) {
	for i := len(s) - 1; i >= 0; i-- {
		err = errors.Join(err, s[i].bridge.Resume())
	}
	return err
}

func (s *sentryDisks) close() (err error) {
	for i := len(*s) - 1; i >= 0; i-- {
		err = errors.Join(err, (*s)[i].bridge.Close())
	}
	*s = nil
	return err
}
