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
	name   string
	bridge *gvisorblock.Bridge
}

func (s *sentryDisks) open(ctx context.Context, disks []DiskBackend, cfg *config.SandboxConfig, ctl *vhost.IOController) error {
	if len(*s) != 0 || cfg == nil || len(disks) != 1+len(cfg.Boot.Disks) || !disks[0].Overlay {
		return errors.New("gvisor: invalid disk topology")
	}
	if err := validateSentryDisks(cfg); err != nil {
		return err
	}
	var next sentryDisks
	for i, d := range disks {
		name := ""
		if i > 0 {
			name = cfg.Boot.Disks[i-1].Name
		}
		if d.Slot || d.Cow == nil || (i > 0 && name == "") {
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
		next = append(next, sentryDisk{name, b})
	}
	*s = next
	return nil
}

// Keep the root ABI and restore image descriptor stable. TAP, when
// present, is appended after all disk handles by attachSentryQueue.
func (s sentryDisks) arguments(state *os.File) ([]*os.File, []string) {
	lo, up := s[0].bridge.Files()
	files := []*os.File{lo, up}
	args := []string{"kuasar-mount", "--lower-fd=3", "--upper-fd=4"}
	if state != nil {
		files = append(files, state)
		args = []string{"restore", "--direct-io=off", "--background=true", "--image-path=/proc/self/fd/5", "--kuasar-lower-fd=3", "--kuasar-upper-fd=4"}
	}
	var specs []string
	for _, d := range s[1:] {
		l, u := d.bridge.Files()
		spec := hex.EncodeToString([]byte(d.name))
		if l != nil {
			spec += fmt.Sprintf(":%d", 3+len(files))
			files = append(files, l)
		}
		specs = append(specs, fmt.Sprintf("%s:%d", spec, 3+len(files)))
		files = append(files, u)
	}
	if len(specs) > 0 {
		args = append(args, "--kuasar-disks="+strings.Join(specs, ","))
	}
	return files, args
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
