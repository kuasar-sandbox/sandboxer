package memorycheckpoint

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
)

// MaxCapacity is the existing v4 single-DIFF logical capacity limit. Ordinary
// snapshots and legacy readers retain their original capacity limits.
const MaxCapacity uint64 = 32 << 30

// MemoryVersion binds a cumulative local view to one exact named DIFF root.
// The ordered external baseline is committed in BaseID; it is not flattened.
type MemoryVersion struct {
	Version      int    `json:"version"`
	MemoryID     string `json:"memory_id"`
	CheckpointID string `json:"checkpoint_id"`
	DiffID       string `json:"diff_id"`
	Generation   uint64 `json:"generation"`
	Size         uint64 `json:"size"`
	BaseID       string `json:"base_id"`
}

func (v MemoryVersion) Validate() error {
	if v.Version != 1 || !validID(v.MemoryID) || !validID(v.DiffID) || !validCheckpointID(v.CheckpointID) || v.Generation == 0 || v.Size == 0 || v.Size%pageSize != 0 || v.Size > MaxCapacity || v.BaseID == "" {
		return holder.ErrConflict
	}
	return nil
}

func (v MemoryVersion) Output() holder.VersionOutput {
	return holder.VersionOutput{Path: filepath.Join("memory", "diffs", v.DiffID+".diff"), DiffID: v.DiffID, CheckpointID: v.CheckpointID}
}

func (v MemoryVersion) Ref() string { return "@kuasar.memory." + v.MemoryID }

func ReadVersion(r holder.Record) (*MemoryVersion, error) {
	if r.Origin.Kind != "memfd" || len(r.Evidence) == 0 {
		return nil, nil
	}
	var v MemoryVersion
	d := json.NewDecoder(bytes.NewReader(r.Evidence))
	d.DisallowUnknownFields()
	if err := d.Decode(&v); err != nil {
		return nil, err
	}
	if d.Decode(new(any)) != io.EOF || v.Validate() != nil || r.ID != v.MemoryID || r.LocalRef != v.Ref() {
		return nil, holder.ErrConflict
	}
	if len(r.Versions) != 1 || r.Versions[0] != v.Output() {
		return nil, holder.ErrConflict
	}
	return &v, nil
}

func (v MemoryVersion) Open(ctx context.Context, directory string, key *[32]byte, required bool) (*diffstore.View, error) {
	if err := v.Validate(); err != nil {
		return nil, err
	}
	view, err := diffstore.OpenExport(ctx, filepath.Join(directory, v.Output().Path), v.CheckpointID, key)
	if err != nil {
		return nil, err
	}
	info := view.Info()
	if info.DiffID != v.DiffID || info.BaseID != v.BaseID || info.LogicalSize != int64(v.Size) || view.FrozenGeneration() != v.Generation {
		return nil, errors.Join(holder.ErrConflict, view.Close())
	}
	if required && !info.Encrypted {
		return nil, errors.Join(diffstore.ErrPlaintextForbidden, view.Close())
	}
	return view, nil
}

func ValidateCapacity(size uint64) error {
	if size > MaxCapacity {
		return fmt.Errorf("checkpoint memory capacity must not exceed 32 GiB")
	}
	return nil
}
