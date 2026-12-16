package artifact

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

// LiveCheckpoint is the durable public recipe for a retained E or S+E.
// Re-open the same frozen root with PlanCheckpointLive and compare the
// selected report before serving it. No process handles are serialized.
type LiveCheckpoint struct {
	Version int                  `json:"version"`
	Report  LivePublishReport    `json:"report"`
	Disks   []LiveCheckpointDisk `json:"disks,omitempty"`
}

type LiveCheckpointDisk struct {
	Name        string   `json:"name"`
	SizeBytes   int64    `json:"sizeBytes"`
	Unbound     bool     `json:"unbound,omitempty"`
	Disk        *DiskV1  `json:"disk,omitempty"`
	RemovedRefs []string `json:"removedRefs,omitempty"`
}

// The whole-E recipe is not always a DiskV1. A legacy retained layer can
// contain an E trailer, and a retained top over a Live parent
// needs a capacity. Use the same selected reader and report as admission.
// Its temporary inventory must never expand the whole-E service.
func (p *Publisher) projectRetainedDisks(ctx context.Context, src FrozenPublishSource) error {
	served := func(ref string) bool { _, ok := p.live.objects[ref]; return ok }
	for _, d := range p.live.sandbox.Boot.Disks {
		if d.Unbound() || d.Overlay != nil {
			continue
		}
		retained := func(ref string) bool { return !served(ref) }
		legacy := !d.PureBlock && (retained(d.Base) || slices.ContainsFunc(d.BaseFromRefs, retained))
		needsSize := d.Binding == nil && retained(d.Base) && slices.ContainsFunc(d.BaseFromRefs, served)
		if !legacy && !needsSize {
			continue
		}
		src.DiskName = d.Name
		reader := *p
		target := newLivePublishTarget()
		target.sandboxID, target.checkpointID = p.live.sandboxID, p.live.checkpointID
		reader.target, reader.live = target, target
		view := &LivePlan{owner: target}
		err := reader.planLiveDisk(ctx, src, view)
		closeErr := view.Close()
		if closeErr != nil || ctx.Err() != nil {
			return errors.Join(err, closeErr, ctx.Err())
		}
		entry := LiveCheckpointDisk{Name: d.Name}
		if d.Binding != nil {
			entry.SizeBytes = d.Binding.SizeBytes
		}
		// An inaccessible retained carrier can still be forwarded as
		// part of E. Never present its unchecked bytes as a DiskV1.
		if err == nil {
			entry.SizeBytes, entry.Disk, entry.RemovedRefs = *view.Disk.Size, view.Disk, view.DiskReport.RemovedRefs
		} else if !legacy {
			return fmt.Errorf("project retained disk %s: %w", d.Name, err)
		}
		if p.live.retainedDisks == nil {
			p.live.retainedDisks = make(map[string]LiveCheckpointDisk)
		}
		p.live.retainedDisks[d.Name] = entry
	}
	return nil
}

func (p *LivePlan) Checkpoint() (LiveCheckpoint, error) {
	if p == nil || p.owner == nil || p.owner.sandboxID == "" || p.owner.sandbox == nil || !p.Report.Refs || !p.Report.Live {
		return LiveCheckpoint{}, errors.New("missing managed Live plan")
	}
	out := LiveCheckpoint{Version: 1, Report: p.Report}
	for _, d := range p.owner.sandbox.Boot.Disks {
		if projected, ok := p.owner.retainedDisks[d.Name]; ok {
			out.Disks = append(out.Disks, projected)
			continue
		}
		entry := LiveCheckpointDisk{Name: d.Name, Unbound: d.Unbound()}
		switch {
		case d.Unbound():
			size, err := d.Slot.Capacity()
			if err != nil {
				return LiveCheckpoint{}, err
			}
			entry.SizeBytes = size
		case d.Binding != nil:
			entry.SizeBytes = d.Binding.SizeBytes
		default:
			if object, served := p.owner.objects[d.Base]; served {
				entry.SizeBytes = int64(object.metadata.PayloadSize)
			}
		}
		if !entry.Unbound && d.Overlay == nil && d.Base != "" {
			entry.Disk = &DiskV1{Kind: "disk", Version: 1, Base: d.Base, BaseFromRefs: slices.Clone(d.BaseFromRefs)}
			if entry.SizeBytes > 0 {
				entry.Disk.Size = &entry.SizeBytes
			}
		}
		out.Disks = append(out.Disks, entry)
	}
	return out, nil
}

// SandboxReport drops memory dependencies without opening S.
func (c LiveCheckpoint) SandboxReport() (LivePublishReport, error) {
	if c.Version != 1 {
		return LivePublishReport{}, errors.New("unsupported Live plan version")
	}
	r := PublishReport{Refs: true, SandboxRef: c.Report.SandboxRef, SandboxRefs: c.Report.SandboxRefs, RemovedRefs: []string{}}
	inventory, err := liveInventory([]string{r.SandboxRef}, r.SandboxRefs)
	if err != nil {
		return LivePublishReport{}, err
	}
	return NewLivePublishReport(r, inventory, RoleSandbox)
}

// SelectDisk never opens other members of the frozen checkpoint.
func (c LiveCheckpoint) SelectDisk(name string) (DiskV1, LiveDiskReport, error) {
	if c.Version != 1 {
		return DiskV1{}, LiveDiskReport{}, errors.New("unsupported Live plan version")
	}
	for _, entry := range c.Disks {
		if entry.Name != name {
			continue
		}
		if entry.Unbound {
			return DiskV1{}, LiveDiskReport{}, ErrDiskUnbound
		}
		if entry.Disk == nil {
			return DiskV1{}, LiveDiskReport{}, fmt.Errorf("%w: %s", ErrDiskLayout, name)
		}
		d := *entry.Disk
		layers := append([]string{d.Base}, d.BaseFromRefs...)
		report, err := (DiskExportResult{Disk: d, DiskRefs: layers, RemovedRefs: append([]string{}, entry.RemovedRefs...)}).Report()
		if err != nil {
			return DiskV1{}, LiveDiskReport{}, err
		}
		inventory, err := liveInventory(report.DiskRefs)
		if err != nil {
			return DiskV1{}, LiveDiskReport{}, err
		}
		result, err := NewLiveDiskReport(report, inventory)
		return d, result, err
	}
	return DiskV1{}, LiveDiskReport{}, ErrDiskNotFound
}
