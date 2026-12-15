package sandbox

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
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
	// A bitmap layer may scan the entire request before another layer
	// clips the run. Start with one DIFF presence window, then use the last
	// two advances so an isolated data page does not shrink the next hole
	// probe to one page. Each advance contributes to at most two probes.
	const maxProbe = diffstore.MaxPresencePages * diffstore.PageSize
	for _, source := range sources {
		size := source.Size()
		previous, last := uint64(0), uint64(maxProbe)
		for off := uint64(0); off < size; {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			limit := min(size-off, maxProbe, previous+last)
			run, err := source.RunAt(off, limit)
			if err != nil {
				return false, err
			}
			if run == nil || run.Offset() != off || run.End() <= off || run.End() > off+limit {
				return false, errors.New("invalid checkpoint memory extent")
			}
			if run.End()%diffstore.PageSize != 0 {
				return false, nil
			}
			previous, last = last, run.End()-off
			off = run.End()
		}
	}
	return true, nil
}
