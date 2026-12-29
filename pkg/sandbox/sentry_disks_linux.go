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

// One entry and one I/O budget per logical disk, root first. Empty slots
// reserve their position and budget without opening a bridge. An overlay's
// immutable lower and mutable upper share the same budget.
type sentryDisks []sentryDisk
type sentryDisk struct {
	name         string
	overlay      bool
	slot         *sentrySlot
	bridge       *gvisorblock.Bridge
	lower, upper *os.File // Borrowed from bridge until close.
}

type sentrySlot struct {
	declared int64 // Zero adopts the medium's size.
	binding  *config.SlotBinding
	budget   *vhost.DiskIOBudget
	pending  bool // Writer committed, awaiting Sentry acknowledgement.
}

// The capture gate serializes slot commits and capture. Inventory readers
// hold diskStateMu, which also protects both changes to pending.
func (s sentryDisks) pending() bool {
	for i := range s {
		if slot := s[i].slot; slot != nil && slot.pending {
			return true
		}
	}
	return false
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
		disk := sentryDisk{overlay: !cfg.SingleDisk()}
		if i > 0 {
			data := cfg.Boot.Disks[i-1]
			disk.name, disk.overlay = data.Name, data.Overlay != nil
			if data.Slot != nil {
				capacity, _ := data.Slot.Capacity() // validated above
				disk.slot = &sentrySlot{declared: capacity, binding: data.Binding}
			}
		}
		empty := disk.slot != nil && disk.slot.binding == nil
		if d.Slot != (disk.slot != nil) || (d.Cow == nil) != empty || d.Overlay != disk.overlay || disk.overlay != (d.Reader != nil) || (i > 0 && disk.name == "") {
			return errors.Join(fmt.Errorf("gvisor: invalid disk %d", i), next.close())
		}
		var budget *vhost.DiskIOBudget
		if ctl != nil {
			budget = ctl.NewDisk()
		}
		if empty {
			disk.slot.budget = budget
			next = append(next, disk)
			continue
		}
		if disk.slot != nil && d.Cow.Size() != disk.slot.binding.SizeBytes {
			return errors.Join(fmt.Errorf("gvisor: slot %q writer capacity mismatch", disk.name), next.close())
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
		disk.bridge = b
		disk.lower, disk.upper = b.Files()
		next = append(next, disk)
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
		empty := d.slot != nil && d.slot.binding == nil
		if d.slot != nil && (i == 0 || d.overlay || d.slot.pending || (empty && d.bridge != nil)) {
			return nil, nil, fmt.Errorf("gvisor: invalid slot at disk %d", i)
		}
		if d.overlay != (d.lower != nil) || (d.upper == nil) != empty || (!d.overlay && fresh&(1<<i) != 0) || (i > 0 && d.name == "") {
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
		if d.slot != nil {
			spec += fmt.Sprintf(":s:%d", d.slot.declared)
			if d.slot.binding == nil {
				specs = append(specs, spec)
				continue
			}
			spec += fmt.Sprintf(":%x:%d", d.slot.binding.ID, d.slot.binding.SizeBytes)
		}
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

// activate donates the same private handle and binding identity on every
// retry. The Sentry owns first access, including filesystem validation.
func (s *sentryProcess) activate(ctx context.Context, ordinal int) error {
	d := &s.disks[ordinal+1]
	b := d.slot.binding
	arg := fmt.Sprintf("--kuasar-slot=%d:%x:%x:%d:3", ordinal, d.name, b.ID, b.SizeBytes)
	return s.run(ctx, []*os.File{d.upper}, "kuasar-mount", arg)
}

// On a partial fence the owner rolls back any prepared checkpoint,
// then resumes admission on every bridge before unpausing the Sentry.
func (s sentryDisks) fence(ctx context.Context) error {
	for i, d := range s {
		if d.slot != nil && d.slot.binding == nil {
			continue
		}
		if err := d.bridge.Fence(ctx); err != nil {
			return fmt.Errorf("fence disk %d: %w", i, err)
		}
	}
	return nil
}

func (s sentryDisks) resume() (err error) {
	for i := len(s) - 1; i >= 0; i-- {
		if s[i].bridge != nil {
			err = errors.Join(err, s[i].bridge.Resume())
		}
	}
	return err
}

func (s *sentryDisks) close() (err error) {
	for i := len(*s) - 1; i >= 0; i-- {
		if (*s)[i].bridge != nil {
			err = errors.Join(err, (*s)[i].bridge.Close())
		}
	}
	*s = nil
	return err
}
