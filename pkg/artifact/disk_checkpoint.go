package artifact

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"golang.org/x/sys/unix"
)

// DiskCheckpoint is local managed metadata, never a DiskV1 or a synthetic E.
type DiskCheckpoint struct {
	Version      int                       `json:"version"`
	Kind         string                    `json:"kind"`
	SandboxID    string                    `json:"sandbox_id"`
	Run          *CurrentRun               `json:"run,omitempty"`
	DirectoryID  string                    `json:"directory_id"`
	CheckpointID string                    `json:"checkpoint_id"`
	Generation   string                    `json:"generation,omitempty"`
	DiffID       string                    `json:"diff_id"`
	Capacity     int64                     `json:"capacity"`
	BaseID       string                    `json:"base_id"`
	Disk         config.PortableDiskConfig `json:"disk"`
	Locations    config.RefLocations       `json:"locations,omitempty"`
}

func (d DiskCheckpoint) validate() error {
	if d.Version != 1 || d.Kind != "disk-checkpoint" || d.SandboxID == "" || d.DirectoryID == "" {
		return errors.New("invalid disk checkpoint descriptor")
	}
	if d.Run != nil {
		if err := d.Run.Validate(); err != nil {
			return err
		}
		if d.Run.SandboxID != d.SandboxID {
			return errors.New("disk checkpoint producer mismatch")
		}
	}
	if err := sandboxfile.ValidateCheckpointID(d.CheckpointID); err != nil {
		return err
	}
	if err := sandboxfile.ValidateFrozenGeneration(d.Generation); err != nil {
		return err
	}
	if _, err := checkpointDiffPath("", d.DiffID); err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := diffstore.ValidateWritableSize(d.Capacity); err != nil {
		return err
	}
	if d.Capacity <= 0 || d.Disk.Name == "" || d.Disk.Unbound() || d.Disk.Overlay != nil || d.BaseID != DiffCheckpointBaseID(d.Disk.PortableRootConfig) {
		return errors.New("invalid disk checkpoint graph")
	}
	if d.Disk.Binding != nil && d.Disk.Binding.SizeBytes != d.Capacity {
		return errors.New("disk checkpoint binding capacity mismatch")
	}
	// Reuse the portable disk graph validator without inventing a public E.
	if err := config.ValidateCheckpointDataDisk(d.Disk); err != nil {
		return err
	}
	return nil
}
func diskCheckpointName(id string) string {
	return fmt.Sprintf("%x.disk-checkpoint", sha256.Sum256([]byte(id)))
}
func CheckDiskCheckpointIDAvailable(directory, id string) error {
	_, err := os.Lstat(filepath.Join(directory, diskCheckpointName(id)))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.New("checkpoint ID already exists in this owner")
}
func managedDiskCheckpointName(name string) bool {
	stem, ok := strings.CutSuffix(name, ".disk-checkpoint")
	if !ok || len(stem) != 64 {
		return false
	}
	for _, c := range stem {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}
func WriteDiskCheckpoint(owner *diffstore.DirectoryOwner, run *CurrentRun, sandboxID, id, diffID string, capacity int64, disk config.PortableDiskConfig, locations config.RefLocations) (string, error) {
	return WriteDiskCheckpointContext(context.Background(), owner, run, sandboxID, id, diffID, capacity, disk, locations)
}

// WriteDiskCheckpointContext identifies errors after root submission with
// ErrCaptureCommitted so the runtime retains the version only at that boundary.
func WriteDiskCheckpointContext(ctx context.Context, owner *diffstore.DirectoryOwner, run *CurrentRun, sandboxID, id, diffID string, capacity int64, disk config.PortableDiskConfig, locations config.RefLocations) (string, error) {
	if owner == nil {
		return "", errors.New("disk checkpoint requires owner")
	}
	if err := owner.Validate(); err != nil {
		return "", err
	}
	d := DiskCheckpoint{Version: 1, Kind: "disk-checkpoint", SandboxID: sandboxID, Run: run, DirectoryID: owner.Identity, CheckpointID: id, Generation: sandboxfile.NewFrozenGeneration(), DiffID: diffID, Capacity: capacity, BaseID: DiffCheckpointBaseID(disk.PortableRootConfig), Disk: disk, Locations: locations}
	if err := d.validate(); err != nil {
		return "", err
	}
	raw, err := json.Marshal(d)
	if err != nil {
		return "", err
	}
	name := diskCheckpointName(id)
	path := filepath.Join(owner.Directory, name)
	attempted, err := commitLocalCaptureDescriptor(ctx, path, raw)
	if err != nil {
		if attempted {
			return path, errors.Join(snapshot.ErrCaptureCommitted, err)
		}
		return "", err
	}
	return path, nil
}
func ReadDiskCheckpoint(path string) (DiskCheckpoint, error) {
	var d DiskCheckpoint
	if _, err := readCurrentJSON(path, &d); err != nil {
		return d, err
	}
	if err := d.validate(); err != nil {
		return d, err
	}
	var st unix.Stat_t
	if err := unix.Lstat(filepath.Join(filepath.Dir(path), "diffs", ".owner.lock"), &st); err != nil {
		return d, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || fmt.Sprintf("%x:%x", st.Dev, st.Ino) != d.DirectoryID {
		return d, errors.New("disk checkpoint directory identity mismatch")
	}
	return d, nil
}
func (s *ProcessStorage) publishDiskCheckpoint(ctx context.Context, path string, req diskPublishInput, before *[]string) (out DiskV1, retErr error) {
	guard, err := LockCheckpointSources(ctx, filepath.Dir(path))
	if err != nil {
		return out, err
	}
	defer func() { retErr = errors.Join(retErr, guard.Close()) }()
	d, err := ReadDiskCheckpoint(path)
	if err != nil {
		return out, err
	}
	locations := maps.Clone(d.Locations)
	if locations == nil {
		locations = config.RefLocations{}
	}
	for name, path := range req.RefLocations {
		if old, ok := locations[name]; ok && old != path {
			return out, fmt.Errorf("checkpoint location %s conflicts with saved binding", name)
		}
		locations[name] = path
	}
	p := newPublisher(s, locations, nil, nil)
	if before != nil {
		p.report = &publicationReport{}
	}
	top, err := s.openCheckpointVersion(ctx, filepath.Dir(path), d.CheckpointID, d.DiffID)
	if err != nil {
		return out, err
	}
	if top.Info().BaseID != d.BaseID || int64(top.Size()) != d.Capacity {
		return out, errors.Join(errors.New("disk checkpoint fixed view mismatch"), top.Close())
	}
	scope := publishScope{relativeDir: filepath.Dir(path), fetcher: s.Fetcher()}
	layers, err := p.openDiskLayers(ctx, d.Disk, scope, top)
	if err != nil {
		return out, err
	}
	if before != nil {
		for _, ref := range p.report.before {
			if raw, ok := knownScopedRef(ref.raw, ref.scope); ok {
				*before = append(*before, raw)
			}
		}
	}
	return s.publishSavedDisk(ctx, req, layers)
}

func (k *checkpointKeep) planDiskCheckpoint(ctx context.Context, c Checkpoint) error {
	path := c.DiskCheckpoint
	if !filepath.IsAbs(path) {
		path = filepath.Join(c.Directory, path)
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	d, err := ReadDiskCheckpoint(path)
	if err != nil {
		return err
	}
	if d.SandboxID != c.SandboxID {
		return errors.New("disk checkpoint producer mismatch")
	}
	for name, path := range d.Locations {
		if old, ok := k.p.locations[name]; ok && old != path {
			return fmt.Errorf("checkpoint location %s conflicts with retained binding", name)
		}
		if k.p.locations == nil {
			k.p.locations = config.RefLocations{}
		}
		k.p.locations[name] = path
	}
	directory := filepath.Dir(path)
	if k.sourceDirectories == nil {
		k.sourceDirectories = map[string]bool{}
	}
	k.sourceDirectories[directory] = true
	if k.sourceDiffVersions == nil {
		k.sourceDiffVersions = map[string]map[string]map[string]bool{}
	}
	if k.sourceDiffVersions[directory] == nil {
		k.sourceDiffVersions[directory] = map[string]map[string]bool{}
	}
	if k.sourceDiffVersions[directory][d.DiffID] == nil {
		k.sourceDiffVersions[directory][d.DiffID] = map[string]bool{}
	}
	k.sourceDiffVersions[directory][d.DiffID][d.CheckpointID] = true
	if directory == k.directory {
		k.files[filepath.Base(path)] = true
		if k.diffVersions == nil {
			k.diffVersions = map[string]map[string]bool{}
		}
		if k.diffVersions[d.DiffID] == nil {
			k.diffVersions[d.DiffID] = map[string]bool{}
		}
		k.diffVersions[d.DiffID][d.CheckpointID] = true
	}
	for _, raw := range append([]string{d.Disk.Base}, d.Disk.BaseFromRefs...) {
		if raw == "" {
			continue
		}
		if _, err := k.retain(ctx, raw, publishScope{relativeDir: directory, fetcher: k.p.storage.Fetcher()}); err != nil {
			return err
		}
	}
	return nil
}
