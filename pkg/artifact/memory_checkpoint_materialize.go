package artifact

import (
	"context"
	"errors"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

// materializeMemoryCheckpointRoot converts the local single-layer view into
// portable Snapshot semantics. Only the original current top can be W; all
// internal history is a separate dirty H. This function is shared by normal
// publication and the rewrite planner, before either emits the public root.
func (p *Publisher) materializeMemoryCheckpointRoot(ctx context.Context, root *snapshotfile.Root, inherited string) (_ *snapshotfile.Root, _ func() error, retErr error) {
	local := root.LocalCheckpoint
	if local == nil {
		return root, func() error { return nil }, nil
	}
	cfg, err := snapshot.ParseConfig(root.SnapshotConfig)
	if err != nil {
		return nil, nil, err
	}
	cleanup := func() error { return nil }
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, cleanup())
		}
	}()
	// BuildCaptureSource uses FileSink only to select its bounded tarstream
	// memory budget. This discriminator never writes bytes or creates a directory.
	var sink snapshot.ArtifactSink
	if _, directory := p.target.(*locationPublishTarget); directory && p.outputFormat(inherited) == "local" {
		sink = snapshot.NewFileSink("", "memory-checkpoint-materialize", p.storage.LocalCodec(), p.storage.LocalRequired(), p.logf)
		defer func() { retErr = errors.Join(retErr, sink.Close()) }()
	}
	mem, dirty := root.Memory, []byte(nil)
	coverage, values := sparse.Source(local.Top), sparse.Source(local.Top)
	if local.HistoryFull != nil {
		coverage = layerMemorySources(snapshot.DataCoverage(local.Top), local.HistoryFull)
		values = layerMemorySources(local.Top, local.HistoryFull)
	} else {
		coverage = snapshot.DataCoverage(local.Top)
	}
	if local.Descriptor.WorkingSet {
		mem, dirty = borrowedMemorySource{local.Top}, local.TopDirty
		coverage, values = snapshot.DataCoverage(local.Top), local.Top
		if local.History != nil {
			historySource, _, err := snapshot.BuildCaptureSource(ctx, sink, local.History, nil,
				root.ConfigJSON, root.StateJSON, root.SnapshotConfig, local.HistoryFull, local.HistoryFull, nil, p.logf)
			if err != nil {
				return nil, nil, err
			}
			raw, err := p.registerFrozenSource(ctx, RoleSnapshot, historySource, inherited)
			if err != nil {
				return nil, nil, err
			}
			cfg.FromRefs = append([]string{raw}, cfg.FromRefs...)
		}
	}
	encoded, err := snapshot.MarshalConfig(cfg)
	if err != nil {
		return nil, nil, err
	}
	source, _, err := snapshot.BuildCaptureSource(ctx, sink, mem, dirty, root.ConfigJSON, root.StateJSON,
		encoded, coverage, values, nil, p.logf)
	if err != nil {
		return nil, nil, err
	}
	materialized, err := snapshotfile.Open(ctx, borrowedMemorySource{source})
	if err != nil {
		return nil, nil, err
	}
	return materialized, cleanup, nil
}
