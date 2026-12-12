package artifact

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

type frozenHolderStream struct {
	sparse.Source
	file *os.File
}

func (s *frozenHolderStream) Close() error { return s.file.Close() }

// HolderMemoryTask uses the same Runtime as Live tasks. The caller owns the
// inherited FD until Prepare succeeds, including the all-local reuse branch.
func (s *ProcessStorage) HolderMemoryTask(directory, owner, id, mode string, file *os.File) (holder.Task, error) {
	if mode != "local" && mode != "bundle" {
		return holder.Task{}, errors.New("holder: checkpoint mode must be local or bundle")
	}
	object, record, err := memorycheckpoint.ReadObject(directory, id)
	if err != nil {
		return holder.Task{}, err
	}
	record, err = s.recoverMemoryVersion(context.Background(), directory, object, record)
	if err != nil {
		return holder.Task{}, err
	}
	if !record.Complete {
		if err = memorycheckpoint.ValidateInherited(file, object); err != nil {
			return holder.Task{}, err
		}
	}
	store, err := holder.NewStore(directory)
	if err != nil {
		return holder.Task{}, err
	}
	record.Owner = owner
	if !record.Complete {
		record.Provider = nil
	}
	open := func(ctx context.Context, raw string) (fetch.Stream, error) {
		ref, err := manifest.ParseRef(raw)
		if err != nil || ref.Scheme != manifest.RefSchemeFile || ref.Digest == "" {
			return nil, holder.ErrProtocol
		}
		path, err := manifest.RefLocations(nil).ResolveFile(ref, directory)
		if err != nil {
			return nil, err
		}
		return s.OpenFileWithLocations(ctx, path, ref, nil)
	}
	task := holder.Task{Record: record, Local: s.projectedMemoryLocal(directory, object.Descriptor, open), Cleanup: store.CleanupOwned}
	task.Prepare = func(ctx context.Context) (fetch.Stream, holder.Metadata, error) {
		view, err := memorycheckpoint.ReadObjectMap(ctx, object.Descriptor, open)
		if err != nil {
			return nil, holder.Metadata{}, err
		}
		source, _, err := snapshot.CaptureMemory(file, view, object.Descriptor.WorkingSet)
		if err != nil {
			return nil, holder.Metadata{}, err
		}
		return &frozenHolderStream{Source: source, file: file}, *record.Metadata, nil
	}
	task.Save = func(ctx context.Context, source sparse.Source, r holder.Record) (holder.Completion, fetch.Stream, error) {
		if object.Versioned {
			done, err := s.saveMemoryVersion(ctx, directory, object, source, r, open)
			if err != nil {
				return done, nil, err
			}
			latest, err := store.Read(r.ID)
			if err != nil {
				return done, nil, err
			}
			latest.Complete, latest.LocalRef, latest.Evidence = true, done.Ref, done.Evidence
			local, err := task.Local(ctx, latest)
			return done, local, err
		}
		workspace, err := store.Workspace(r.ID, owner)
		if err != nil {
			return holder.Completion{}, nil, err
		}
		var sink snapshot.ArtifactSink
		if mode == "local" {
			sink = snapshot.NewFileSink(workspace, owner, s.LocalCodec(), s.LocalRequired(), nil)
		} else {
			cfg := s.ManifestConfig()
			if cfg == nil || s.CustomerKeyFunc() == nil {
				return holder.Completion{}, nil, holder.ErrProtocol
			}
			admission, err := cfg.WriteAdmission(ctx)
			if err != nil {
				return holder.Completion{}, nil, err
			}
			sink, err = snapshot.NewCheckpointBundleSink(workspace, owner, cfg, s.CustomerKeyFunc(), admission, nil)
			if err != nil {
				return holder.Completion{}, nil, err
			}
		}
		var raw, path string
		if local, ok := sink.(*snapshot.FileSink); ok {
			raw, path, err = local.AbsorbMemorySource(ctx, source)
		} else {
			raw, path, err = sink.AbsorbImageSource(ctx, source)
		}
		err = errors.Join(err, sink.Close())
		if err != nil {
			return holder.Completion{}, nil, err
		}
		ref, err := holderLocalReference(directory, path, raw)
		if err != nil {
			return holder.Completion{}, nil, err
		}
		// A successful dump is final even if a subsequent local open fails.
		// Runtime owns the separate Local validation/retry phase.
		return holder.Completion{Ref: ref}, nil, nil
	}
	return task, nil
}

func holderLocalReference(directory, path, raw string) (string, error) {
	ref, err := manifest.ParseRef(raw)
	if err != nil || ref.Scheme != manifest.RefSchemeFile || ref.Digest == "" {
		return "", holder.ErrProtocol
	}
	relative, err := filepath.Rel(directory, path)
	if err != nil || !filepath.IsLocal(relative) {
		return "", holder.ErrConflict
	}
	ref.Path = relative
	return ref.String(), nil
}
