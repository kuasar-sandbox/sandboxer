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
	Name      string  `json:"name"`
	SizeBytes int64   `json:"sizeBytes"`
	Unbound   bool    `json:"unbound,omitempty"`
	Disk      *DiskV1 `json:"disk,omitempty"`
}

// A portable top above a Live parent has no service object of its own.
// A managed Live disk needs an exact capacity. Use the selected-disk reader
// for just that top, without pinning it or opening any parents. Wholly
// portable graphs can keep their optional size unset and stay offline.
func (p *Publisher) measureRetainedBases(ctx context.Context) error {
	reader := *p
	reader.live, reader.report = nil, nil
	served := func(ref string) bool { _, ok := p.live.objects[ref]; return ok }
	for _, d := range p.live.sandbox.Boot.Disks {
		if d.Unbound() || d.Binding != nil || d.Overlay != nil {
			continue
		}
		if served(d.Base) || !slices.ContainsFunc(d.BaseFromRefs, served) {
			continue
		}
		d.BaseFromRefs = nil
		layers, err := reader.openDiskLayers(ctx, d, publishScope{}, nil)
		if err != nil {
			return fmt.Errorf("measure retained disk %s: %w", d.Name, err)
		}
		if err := closeDiskLayers(layers); err != nil {
			return err
		}
		if p.live.retainedSizes == nil {
			p.live.retainedSizes = make(map[string]int64)
		}
		p.live.retainedSizes[d.Name] = int64(layers[0].size)
	}
	return nil
}

func (p *LivePlan) Checkpoint() (LiveCheckpoint, error) {
	if p == nil || p.owner == nil || p.owner.sandboxID == "" || p.owner.sandbox == nil || !p.Report.Refs || !p.Report.Live {
		return LiveCheckpoint{}, errors.New("missing managed Live plan")
	}
	out := LiveCheckpoint{Version: 1, Report: p.Report}
	for _, d := range p.owner.sandbox.Boot.Disks {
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
			} else {
				entry.SizeBytes = p.owner.retainedSizes[d.Name]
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
		report, err := (DiskExportResult{Disk: d, DiskRefs: layers, RemovedRefs: []string{}}).Report()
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
