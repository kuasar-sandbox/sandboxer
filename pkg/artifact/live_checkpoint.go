package artifact

import (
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
			entry.SizeBytes = int64(p.owner.objects[d.Base].metadata.PayloadSize)
		}
		if !entry.Unbound && d.Overlay == nil && entry.SizeBytes > 0 {
			entry.Disk = &DiskV1{Kind: "disk", Version: 1, Size: &entry.SizeBytes, Base: d.Base, BaseFromRefs: slices.Clone(d.BaseFromRefs)}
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
