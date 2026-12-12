package artifact

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestbundle "github.com/kuasar-sandbox/accelerator/pkg/manifest/bundle"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

// DiffCheckpointBaseID binds a DIFF to its complete immutable portable graph.
// The graph must already use the Checkpoint layout (no self placeholder).
func DiffCheckpointBaseID(root config.PortableRootConfig) string {
	// Location and basename select a carrier, not immutable disk identity.
	// Bundle-qualified file refs and manifest refs share the Manifest key.
	identity := func(raw string) string {
		if raw == "" {
			return ""
		}
		ref, err := manifest.ParseRef(raw)
		if err != nil {
			return raw
		}
		if ref.Scheme == manifest.RefSchemeManifest {
			return "manifest:" + ref.Path
		}
		return ref.DigestScheme + ":" + ref.Digest
	}
	clone := root
	clone.Base = identity(root.Base)
	clone.BaseFromRefs = make([]string, len(root.BaseFromRefs))
	for i, raw := range root.BaseFromRefs {
		clone.BaseFromRefs[i] = identity(raw)
	}
	if root.Overlay != nil {
		overlay := *root.Overlay
		overlay.Base = identity(overlay.Base)
		overlay.BaseFromRefs = make([]string, len(root.Overlay.BaseFromRefs))
		for i, raw := range root.Overlay.BaseFromRefs {
			overlay.BaseFromRefs[i] = identity(raw)
		}
		clone.Overlay = &overlay
	}
	raw, _ := json.Marshal(clone)
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

// materializeCheckpointRoot borrows fixed-version logical sources until the
// returned cleanup runs. Publication computes identities and writes final
// carriers without constructing complete temporary file artifacts.
func (p *Publisher) materializeCheckpointRoot(ctx context.Context, scope publishScope, root *sandboxfile.Root) (_ *sandboxfile.Root, _ func() error, retErr error) {
	if root.Checkpoint == nil {
		return root, func() error { return nil }, nil
	}
	if scope.relativeDir == "" {
		return nil, nil, errors.New("checkpoint source has no local carrier directory")
	}
	pins := p.checkpointPins
	ownedPins := pins == nil
	var merged []fetch.Stream
	var stream *checkpointStream
	cleanup := func() (err error) {
		if stream != nil {
			stream.close()
		}
		for _, stream := range merged {
			err = errors.Join(err, stream.Close())
		}
		if ownedPins && pins != nil {
			err = errors.Join(err, pins.Close())
		}
		return err
	}
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, cleanup())
		}
	}()
	var err error
	if pins == nil {
		pins, err = p.storage.PinDiffCheckpoints(ctx, scope.relativeDir, root.Checkpoint)
		if err != nil {
			return nil, nil, err
		}
	} else {
		actual, err := os.Stat(scope.relativeDir)
		if err != nil {
			return nil, nil, err
		}
		if !os.SameFile(actual, pins.identity) {
			return nil, nil, errors.New("checkpoint pinned source directory mismatch")
		}
		if pins.Root.Info().DiffID != root.Checkpoint.Root.DiffID || len(pins.Refs) == 0 || pins.Refs[0].ID != root.Checkpoint.CheckpointID {
			return nil, nil, errors.New("checkpoint pinned source identity mismatch")
		}
		for _, disk := range root.Checkpoint.Disks {
			if disk.DiffID == "" && root.Checkpoint.Version == 2 && pins.Disks[disk.Name] == nil {
				continue
			}
			if pins.Disks[disk.Name] == nil || pins.Disks[disk.Name].Info().DiffID != disk.DiffID {
				return nil, nil, errors.New("checkpoint pinned disk topology mismatch")
			}
		}
	}
	if pins.Root.Info().BaseID != DiffCheckpointBaseID(root.Portable.Boot.Root) {
		return nil, nil, errors.New("checkpoint root base binding mismatch")
	}
	for _, disk := range root.Portable.Boot.Disks {
		if disk.Unbound() {
			continue
		}
		if pins.Disks[disk.Name] == nil || pins.Disks[disk.Name].Info().BaseID != DiffCheckpointBaseID(disk.PortableRootConfig) {
			return nil, nil, fmt.Errorf("checkpoint disk %s base binding mismatch", disk.Name)
		}
	}
	graph, err := root.Portable.Clone()
	if err != nil {
		return nil, nil, err
	}
	refs := make([]string, len(graph.Boot.Disks))
	for i, disk := range graph.Boot.Disks {
		if disk.Unbound() {
			continue
		}
		var view fetch.Stream = borrowedMemorySource{pins.Disks[disk.Name]}
		if disk.PureBlock && len(disk.BaseFromRefs) == config.MaxPortableLayerRefs {
			view, err = p.materializeFullDisk(ctx, scope, disk, pins.Disks[disk.Name])
			if err != nil {
				return nil, nil, err
			}
			merged = append(merged, view)
			graph.Boot.Disks[i].PortableRootConfig = config.PortableRootConfig{}
		}
		refs[i], err = p.registerFrozenSource(ctx, RoleOverlay, view)
		if err != nil {
			return nil, nil, err
		}
	}
	cfg, err := graph.MaterializedCheckpoint(refs)
	if err != nil {
		return nil, nil, err
	}
	runtime, err := config.MarshalPortableSandboxConfig(cfg)
	if err != nil {
		return nil, nil, err
	}
	var payload sparse.Source = pins.Root
	if _, local := p.target.(*locationPublishTarget); local && p.outputFormat("") == "local" {
		stream = &checkpointStream{Source: pins.Root}
		payload = stream
	}
	source, err := sandboxfile.BuildSourceContext(ctx, payload, nil, runtime)
	if err != nil {
		return nil, nil, err
	}
	// Only dependencies need frozen refs. This root is parsed locally and
	// rebuilt after reference rewriting, so hashing it here scans the entire
	// DIFF for an identity that no caller uses. Check the pin before emitting
	// dependencies and let the operation own its lifetime.
	if _, err := pins.Root.RunAt(0, 1); err != nil {
		return nil, nil, err
	}
	materialized, err := sandboxfile.Open(ctx, borrowedMemorySource{source})
	if err != nil {
		return nil, nil, err
	}
	if p.report != nil {
		p.report.checkpoints = append(p.report.checkpoints, checkpointPublication{directory: pins.Directory, identity: pins.identity, refs: append([]DiffCheckpointRef(nil), pins.Refs...)})
	}
	return materialized, cleanup, nil
}

// A checkpoint on a maximum-depth pure block graph must materialize the
// complete view. The checkpoint owner retains the pinned top stream.
func (p *Publisher) materializeFullDisk(ctx context.Context, scope publishScope, disk config.PortableDiskConfig, top fetch.Stream) (_ fetch.Stream, retErr error) {
	streams := []fetch.Stream{borrowedMemorySource{top}}
	defer func() {
		if retErr != nil {
			for _, stream := range streams[1:] {
				retErr = errors.Join(retErr, stream.Close())
			}
		}
	}()
	for _, raw := range append([]string{disk.Base}, disk.BaseFromRefs...) {
		stream, _, err := p.open(ctx, raw, scope)
		if err != nil {
			return nil, err
		}
		streams = append(streams, stream)
		if stream.Size() > top.Size() {
			return nil, errors.New("checkpoint immutable layer exceeds writable capacity")
		}
	}
	return fetch.NewLayered(streams...), nil
}

func (p *Publisher) keepPortable(ctx context.Context, raw string, scope publishScope) (string, bool, error) {
	portable, ok, err := portablePublishRef(raw)
	if err != nil || !ok {
		return portable, ok, err
	}
	ref, err := manifest.ParseRef(raw)
	if err != nil {
		return "", false, err
	}
	if p.transientLocations[ref.Location] {
		return "", false, nil
	}
	// A portable file ref is already published. Retaining its identity is not
	// a storage read: the parent location, contents and key need not be
	// available on this publishing node. Actual opens still enforce policy.
	if ref.Scheme == manifest.RefSchemeManifest {
		if local, ok := scope.fetcher.(*manifestbundle.ManifestFetcher); ok {
			key, err := manifest.ParseKeyRef(ref.Path)
			if err != nil {
				return "", false, err
			}
			selected, err := local.SelectManifest(ctx, key)
			if err != nil {
				return "", false, err
			}
			scope.rememberSelection(raw, selected)
			if selected.Reader != nil {
				return "", false, nil
			}
		}
	}
	return portable, true, nil
}

// MaterializeCheckpoint creates ordinary local artifacts through the same
// publication path used by the CLI. The returned root resolves in directory;
// its output no longer depends on local DIFF versions.
func (s *ProcessStorage) MaterializeCheckpoint(ctx context.Context, input string, locations config.RefLocations, directory string) (PublishResult, error) {
	return s.MaterializePinnedCheckpoint(ctx, input, locations, directory, nil)
}

// MaterializePinnedCheckpoint consumes already pinned versions without another identity lookup.
func (s *ProcessStorage) MaterializePinnedCheckpoint(ctx context.Context, input string, locations config.RefLocations, directory string, pins *PinnedDiffCheckpoints) (result PublishResult, retErr error) {
	directory, err := filepath.Abs(directory)
	if err != nil {
		return result, err
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return result, err
	}
	p := newPublisher(s, locations, newLocationPublishTarget("", directory, s.LocalCodec(), s.LocalRequired(), func(string, ...any) {}), nil)
	p.checkpointPins = pins
	result, retErr = p.Publish(ctx, input)
	retErr = errors.Join(retErr, p.Close())
	if retErr != nil {
		return PublishResult{}, retErr
	}
	return result, nil
}
