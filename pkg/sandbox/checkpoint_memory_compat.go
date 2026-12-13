package sandbox

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
)

// A page DIFF cannot represent a legacy sub-page Hole without overwriting its
// external baseline. Keep that layer and its suffix at the compatibility boundary.
// This only inspects immutable extent metadata before the capture is committed.
func checkpointVersionParents(ctx context.Context, parents []string, opts RunOptions) ([]string, error) {
	for i, raw := range parents {
		ref, err := manifest.ParseRef(raw)
		if err != nil {
			return nil, err
		}
		stream, err := artifact.OpenFileWithLocations(ctx, ref.Path, ref, opts.ManifestCfg, opts.CustomerKeyFn, opts.Fetcher, opts.RefLocations, opts.LocalCodec, opts.LocalRequired)
		if err != nil {
			return nil, err
		}
		root, err := openMemoryCheckpointSnapshot(ctx, opts, stream, filepath.Dir(ref.Path))
		if err != nil {
			return nil, err
		}
		candidate, err := artifact.SnapshotDirtyMemory(root)
		aligned := false
		if err == nil {
			aligned, err = checkpointMemoryPageAligned(ctx, root.Memory, candidate)
		}
		err = errors.Join(err, root.Close())
		if err != nil {
			return nil, err
		}
		if !aligned {
			return parents[:i], nil
		}
	}
	return parents, nil
}

func checkpointMemoryPageAligned(ctx context.Context, sources ...sparse.Source) (bool, error) {
	for _, source := range sources {
		for off := uint64(0); off < source.Size(); {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			run, err := source.RunAt(off, source.Size()-off)
			if err != nil {
				return false, err
			}
			if run == nil || run.Offset() != off || run.End() <= off || run.End() > source.Size() {
				return false, errors.New("invalid checkpoint memory extent")
			}
			if off%4096 != 0 || run.End()%4096 != 0 {
				return false, nil
			}
			off = run.End()
		}
	}
	return true, nil
}
