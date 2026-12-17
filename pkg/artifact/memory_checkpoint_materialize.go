package artifact

import (
	"context"
	"errors"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

// materializeMemoryCheckpointRoot converts the local single-layer view into
// portable Snapshot semantics. Only the original current top can be W; all
// internal history is a separate dirty H. This function is shared by normal
// publication and the rewrite planner, before either emits the public root.
func (p *Publisher) materializeMemoryCheckpointRoot(ctx context.Context, root *snapshotfile.Root) (_ *snapshotfile.Root, _ func() error, retErr error) {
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
	// W and H can have unrelated physical origins. Select the budget
	// from the very same payload format used by the eventual writer.
	tarstream := func(format string) bool {
		return snapshot.RequiresTarstreamMemoryBudget(p.target) && p.outputFormat(format) == "local"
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
		mem, dirty = borrowSource(local.Top), local.TopDirty
		coverage, values = snapshot.DataCoverage(local.Top), local.Top
		if local.History != nil {
			format := carrier.Of(local.History).Format
			historySource, _, err := snapshot.BuildCaptureSourceForCarrier(ctx, tarstream(format), local.History, nil,
				root.ConfigJSON, root.StateJSON, root.SnapshotConfig, local.HistoryFull, local.HistoryFull, nil, p.logf)
			if err != nil {
				return nil, nil, err
			}
			if p.live != nil {
				id := liveMemoryIdentity(root)
				id.Anchor += "/history"
				historySource = &liveFrozenSource{Source: historySource, identity: id}
			}
			raw, err := p.registerFrozenSource(ctx, RoleSnapshot, historySource, format)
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
	source, _, err := snapshot.BuildCaptureSourceForCarrier(ctx, tarstream(carrier.Of(mem).Format), mem, dirty, root.ConfigJSON, root.StateJSON,
		encoded, coverage, values, nil, p.logf)
	if err != nil {
		return nil, nil, err
	}
	materialized, err := snapshotfile.Open(ctx, borrowSource(carrier.Inherit(source, mem)))
	if err != nil {
		return nil, nil, err
	}
	if p.live != nil {
		materialized.FullStream = &liveFrozenSource{Source: materialized.FullStream, identity: liveMemoryIdentity(root)}
	}
	return materialized, cleanup, nil
}
