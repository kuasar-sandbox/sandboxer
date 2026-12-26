package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

func memoryBaseID(baseline []string) string {
	b, _ := json.Marshal(struct {
		Refs []string `json:"refs"`
	}{append([]string{}, baseline...)})
	return fmt.Sprintf("memory/v1/%x", sha256.Sum256(b))
}

func (s *ProcessStorage) memoryKey() (*[32]byte, error) {
	if s.LocalCodec() == nil {
		if s.LocalRequired() {
			return nil, diffstore.ErrEncryptionRequired
		}
		return nil, nil
	}
	if s.CustomerKeyFunc() == nil {
		return nil, diffstore.ErrEncryptionRequired
	}
	key, err := s.CustomerKeyFunc()()
	return &key, err
}

func (s *ProcessStorage) openMemoryVersion(ctx context.Context, directory string, r holder.Record) (*diffstore.View, error) {
	v, err := memorycheckpoint.ReadVersion(r)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, holder.ErrConflict
	}
	key, err := s.memoryKey()
	if err != nil {
		return nil, err
	}
	if key != nil {
		defer clear(key[:])
	}
	return v.Open(ctx, directory, key, s.LocalRequired())
}

type memoryVersionStream struct {
	sparse.Source
	close func() error
}

func (s *memoryVersionStream) Close() error { return s.close() }

type memoryVersionReader struct{ source sparse.Source }

func (r memoryVersionReader) ReadAt(p []byte, off int64) (int, error) {
	return r.ReadAtContext(context.Background(), p, off)
}
func (r memoryVersionReader) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, holder.ErrProtocol
	}
	return r.source.ReadAt(ctx, p, uint64(off))
}

// An already opened incremental reader must keep exactly its original layout.
// Newly opened snapshots take the cumulative version directly instead.
func (s *ProcessStorage) projectedMemoryLocal(directory string, d memorycheckpoint.Descriptor, open func(context.Context, string) (fetch.Stream, error)) holder.LocalOpener {
	return func(ctx context.Context, r holder.Record) (fetch.Stream, error) {
		version, err := memorycheckpoint.ReadVersion(r)
		if err != nil {
			return nil, err
		}
		if version == nil {
			return open(ctx, r.LocalRef)
		}
		view, err := s.openMemoryVersion(ctx, directory, r)
		if err != nil {
			return nil, err
		}
		m, err := memorycheckpoint.ReadObjectMap(ctx, d, open)
		if err != nil {
			return nil, errors.Join(err, view.Close())
		}
		source, _, err := snapshot.CaptureMemory(memoryVersionReader{view}, m, d.WorkingSet)
		if err != nil {
			return nil, errors.Join(err, view.Close())
		}
		return &memoryVersionStream{Source: source, close: view.Close}, nil
	}
}

func waitMemoryDirectory(ctx context.Context, path string) (*diffstore.DirectoryOwner, error) {
	for {
		owner, err := diffstore.LockDirectory(path)
		if !errors.Is(err, diffstore.ErrBusy) {
			return owner, err
		}
		t := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		case <-t.C:
		}
	}
}

// The frozen object identifies S but does not duplicate its executor. Bind the
// child to the canonical metadata of that exact carrier before consuming any
// parent. Opening the execution graph here would recurse into this save.
func versionFrame(ctx context.Context, f memorycheckpoint.FrozenObject, top sparse.Source, open func(context.Context, string) (fetch.Stream, error)) (_ *memoryOpenFrame, retErr error) {
	stream, err := open(ctx, f.SnapshotRef)
	if err != nil {
		return nil, err
	}
	defer func() { retErr = errors.Join(retErr, stream.Close()) }()
	raw, d, err := snapshotfile.ReadConfigAndDescriptor(ctx, stream)
	if err != nil {
		return nil, err
	}
	cfg, err := canonicalMemoryConfig(raw)
	if err != nil {
		return nil, err
	}
	if d == nil || d.Version != memorycheckpoint.ObjectVersion || d.MemoryID != f.Descriptor.MemoryID ||
		cfg.SandboxRef != f.SandboxRef || !slices.Equal(cfg.FromRefs, f.Baseline) {
		return nil, fmt.Errorf("memory version snapshot binding: %w", holder.ErrConflict)
	}
	frame := &memoryOpenFrame{descriptor: &f.Descriptor, config: cfg, top: top, candidates: top}
	if cfg.EffectiveExecutor() == snapshot.ExecutorGVisor {
		data, err := snapshotfile.ReadExecutorConfig(ctx, stream)
		if err != nil {
			return nil, err
		}
		frame.sentry, err = memoryBinding(data, f.Descriptor.Size)
		if err != nil {
			return nil, fmt.Errorf("memory version gvisor binding: %w", err)
		}
	}
	return frame, nil
}

// memoryHistory uses the established legacy candidate-selection rules once.
// The resulting source contains values, not merely this round's dirty bitmap.
func (s *ProcessStorage) memoryHistory(ctx context.Context, directory string, f memorycheckpoint.FrozenObject, top sparse.Source, open func(context.Context, string) (fetch.Stream, error)) (sparse.Source, []io.Closer, *holder.Record, error) {
	if len(f.Descriptor.Parents) == 0 {
		return top, nil, nil, nil
	}
	frame, err := versionFrame(ctx, f, top, open)
	if err != nil {
		return nil, nil, nil, err
	}
	var owners []io.Closer
	var predecessor *holder.Record
	for _, raw := range f.Descriptor.Parents {
		stream, err := open(ctx, raw)
		if err != nil {
			return nil, owners, nil, err
		}
		root, err := s.OpenSnapshot(ctx, stream, SnapshotOpenOptions{LocalDirectory: directory})
		if err != nil {
			return nil, owners, nil, err
		}
		owners = append(owners, root)
		cfg, err := canonicalMemoryConfig(root.SnapshotConfig)
		if err != nil {
			return nil, owners, nil, err
		}
		node := &memoryOpenNode{config: cfg, values: root.Memory}
		if cfg.EffectiveExecutor() == snapshot.ExecutorGVisor {
			node.sentry, err = memoryBinding(root.ConfigJSON, root.Memory.Size())
			if err != nil {
				return nil, owners, nil, fmt.Errorf("memory version gvisor parent binding: %w", err)
			}
		}
		if root.LocalCheckpoint != nil {
			node.local, node.candidates, node.dirty = true, root.LocalCheckpoint.Dirty, root.LocalCheckpoint.Dirty
			// compose rejects foreign identities. Never wait for their saves.
			if len(f.Descriptor.Parents) == 1 && cfg.EffectiveExecutor() == frame.config.EffectiveExecutor() && node.sentry == frame.sentry {
				d := root.LocalCheckpoint.Descriptor
				parent, record, err := memorycheckpoint.ReadObject(directory, d.MemoryID)
				if err != nil && !errors.Is(err, os.ErrNotExist) {
					return nil, owners, nil, err
				}
				if err == nil && parent.Versioned && parent.Descriptor.Size == f.Descriptor.Size && memoryBaseID(parent.Baseline) == memoryBaseID(f.Baseline) {
					// Wait only in the save worker. Both generations can already
					// serve their immutable memory and retire their producers.
					for !record.Complete {
						if record.Provider != nil && record.Provider.Peer != nil {
							alive, aliveErr := record.Provider.Peer.Alive()
							if aliveErr != nil || !alive {
								return nil, owners, nil, errors.Join(holder.ErrUnavailable, aliveErr)
							}
						}
						if record.Error != "" && record.Provider == nil {
							return nil, owners, nil, holder.ErrUnavailable
						}
						t := time.NewTimer(20 * time.Millisecond)
						select {
						case <-ctx.Done():
							t.Stop()
							return nil, owners, nil, ctx.Err()
						case <-t.C:
						}
						_, record, err = memorycheckpoint.ReadObject(directory, d.MemoryID)
						if err != nil {
							return nil, owners, nil, err
						}
					}
					predecessor = &record
				}
			}
		} else {
			node.candidates, err = snapshot.DirtyMemory(root.Memory, root.MemoryDirty)
			if err != nil {
				return nil, owners, nil, err
			}
			node.dirty = node.candidates
		}
		frame.parents = append(frame.parents, node)
	}
	node, _, err := frame.compose(ctx)
	if err != nil {
		return nil, owners, nil, err
	}
	return node.values, owners, predecessor, nil
}

func copyMemoryPages(ctx context.Context, store *diffstore.Store, source sparse.Source) error {
	const pageSize = diffstore.PageSize
	buf := make([]byte, diffstore.MaxBatchPages*pageSize)
	defer clear(buf)
	// WritePages accepts discontiguous blocks. Keep partial batches across
	// holes, which leave the inherited contents untouched.
	pages := make([]diffstore.Page, 0, diffstore.MaxBatchPages)
	flush := func() error {
		if len(pages) == 0 {
			return nil
		}
		if err := store.WritePages(ctx, pages); err != nil {
			return err
		}
		pages = pages[:0]
		return nil
	}
	for off := uint64(0); off < source.Size(); {
		if err := ctx.Err(); err != nil {
			return err
		}
		run, err := source.RunAt(off, source.Size()-off)
		if err != nil {
			return err
		}
		if run == nil || run.Offset() != off || run.End() <= off || run.End() > source.Size() || off%pageSize != 0 || run.End()%pageSize != 0 {
			return holder.ErrConflict
		}
		switch run.Kind() {
		case sparse.Hole:
		case sparse.Zero:
			if err = flush(); err != nil {
				return err
			}
			if err = store.Discard(ctx, int64(off), int64(run.End()-off)); err != nil {
				return err
			}
		case sparse.Data:
			for at := off; at < run.End(); {
				dst := buf[len(pages)*pageSize:]
				n := min(uint64(len(dst)), run.End()-at)
				read, err := source.ReadAt(ctx, dst[:n], at)
				if err != nil && !(err == io.EOF && uint64(read) == n) {
					return err
				}
				if uint64(read) != n {
					return io.ErrUnexpectedEOF
				}
				for i := uint64(0); i < n; i += pageSize {
					pages = append(pages, diffstore.Page{Block: (at + i) / pageSize, Data: dst[i : i+pageSize]})
				}
				if len(pages) == cap(pages) {
					if err = flush(); err != nil {
						return err
					}
				}
				at += n
			}
		default:
			return holder.ErrConflict
		}
		off = run.End()
	}
	return flush()
}

func (s *ProcessStorage) saveMemoryVersion(ctx context.Context, directory string, f memorycheckpoint.FrozenObject, top sparse.Source, record holder.Record, open func(context.Context, string) (fetch.Stream, error)) (done holder.Completion, retErr error) {
	history, owners, predecessor, err := s.memoryHistory(ctx, directory, f, top, open)
	defer func() {
		for i := len(owners) - 1; i >= 0; i-- {
			retErr = errors.Join(retErr, owners[i].Close())
		}
	}()
	if err != nil {
		return done, err
	}
	key, err := s.memoryKey()
	if err != nil {
		return done, err
	}
	if key != nil {
		defer clear(key[:])
	}
	owner, err := waitMemoryDirectory(ctx, filepath.Join(directory, "memory"))
	if err != nil {
		return done, err
	}
	defer func() { retErr = errors.Join(retErr, owner.Close()) }()
	if err = os.MkdirAll(filepath.Join(directory, "memory", "diffs"), 0700); err != nil {
		return done, err
	}
	records, err := holder.NewStore(directory)
	if err != nil {
		return done, err
	}
	base := memoryBaseID(f.Baseline)
	var backend *diffstore.Store
	var output holder.VersionOutput
	source := history
	if len(record.Versions) != 0 {
		if len(record.Versions) != 1 {
			return done, holder.ErrConflict
		}
		output = record.Versions[0]
		if output.CheckpointID != f.Descriptor.CheckpointID {
			return done, holder.ErrConflict
		}
		backend, err = diffstore.Open(filepath.Join(directory, output.Path), diffstore.Options{DiffID: output.DiffID, BaseID: base, LogicalSize: int64(f.Descriptor.Size), Key: key, RequireEncryption: s.LocalRequired()})
		if errors.Is(err, os.ErrNotExist) {
			backend, err = nil, nil
		}
		if err != nil {
			return done, err
		}
		if backend != nil && backend.Info().Encrypted != (key != nil) {
			return done, errors.Join(holder.ErrConflict, backend.Close())
		}
		// Reapplying the exact cumulative view is safe after an interrupted save.
	} else if predecessor != nil {
		version, err := memorycheckpoint.ReadVersion(*predecessor)
		if err != nil {
			return done, err
		}
		if version != nil {
			output = version.Output()
			backend, err = diffstore.Open(filepath.Join(directory, output.Path), diffstore.Options{DiffID: version.DiffID, BaseID: base, LogicalSize: int64(f.Descriptor.Size), Key: key, RequireEncryption: s.LocalRequired()})
			if err != nil {
				return done, err
			}
			view, checkErr := version.Open(ctx, directory, key, s.LocalRequired())
			if checkErr == nil {
				checkErr = view.Close()
			}
			if checkErr != nil {
				backend.Close()
				return done, checkErr
			}
			ids, err := backend.ListCheckpoints(ctx)
			if err != nil {
				backend.Close()
				return done, err
			}
			reused := false
			for _, id := range ids {
				reused = reused || id == f.Descriptor.CheckpointID
			}
			if backend.Info().Encrypted != (key != nil) || !backend.CanResume(version.CheckpointID) || reused {
				if err = backend.Close(); err != nil {
					return done, err
				}
				backend = nil
			} else {
				source = top
				output.CheckpointID = f.Descriptor.CheckpointID
			}
		}
	}
	if backend == nil && len(record.Versions) == 0 {
		output = holder.VersionOutput{Path: filepath.Join("memory", "diffs", record.ID+".diff"), DiffID: record.ID, CheckpointID: f.Descriptor.CheckpointID}
	}
	if err = records.ReserveVersion(record.ID, record.Owner, output); err != nil {
		if backend != nil {
			backend.Close()
		}
		return done, err
	}
	if backend == nil {
		backend, err = diffstore.Create(filepath.Join(directory, output.Path), diffstore.Options{DiffID: output.DiffID, BaseID: base, LogicalSize: int64(f.Descriptor.Size), Key: key, RequireEncryption: s.LocalRequired()})
		if err != nil {
			return done, err
		}
	}
	defer func() { retErr = errors.Join(retErr, backend.Close()) }()
	view, err := backend.Export(ctx, output.CheckpointID)
	if errors.Is(err, diffstore.ErrNotExist) {
		if err = copyMemoryPages(ctx, backend, source); err != nil {
			return done, err
		}
		if err = backend.Checkpoint(ctx, output.CheckpointID); err != nil {
			return done, err
		}
		view, err = backend.Export(ctx, output.CheckpointID)
	}
	if err != nil {
		return done, err
	}
	version := memorycheckpoint.MemoryVersion{Version: 1, MemoryID: record.ID, CheckpointID: output.CheckpointID, DiffID: output.DiffID, Generation: view.FrozenGeneration(), Size: view.Size(), BaseID: base}
	if err = view.Close(); err != nil {
		return done, err
	}
	if err = version.Validate(); err != nil {
		return done, err
	}
	evidence, err := json.Marshal(version)
	if err != nil {
		return done, err
	}
	return holder.Completion{Ref: version.Ref(), Evidence: evidence}, nil
}

// recoverMemoryCompletion serializes completion repair with the saver and binds
// it to the immutable object observed by the caller. An active claim remains
// authoritative even when the saved named version is already visible.
func (s *ProcessStorage) recoverMemoryCompletion(ctx context.Context, directory string, expected holder.Record) (holder.Record, error) {
	if err := ctx.Err(); err != nil {
		return expected, err
	}
	if expected.Complete {
		return expected, nil
	}
	records, err := holder.NewStore(directory)
	if err != nil {
		return expected, err
	}
	origin, err := json.Marshal(expected.Origin)
	if err != nil {
		return expected, err
	}
	validate := func(r holder.Record) error {
		actual, err := json.Marshal(r.Origin)
		if err != nil {
			return err
		}
		if r.ID != expected.ID || r.Origin.Kind != "memfd" || !bytes.Equal(origin, actual) {
			return holder.ErrConflict
		}
		return nil
	}
	err = records.RecoverCompletion(expected.ID, func(r holder.Record) error {
		if err := validate(r); err != nil {
			return err
		}
		frozen, current, err := memorycheckpoint.ReadObject(directory, r.ID)
		if err != nil {
			return err
		}
		if err = validate(current); err != nil {
			return err
		}
		_, err = s.recoverMemoryVersion(ctx, directory, frozen, current)
		return err
	})
	if err != nil {
		return expected, err
	}
	current, err := records.Read(expected.ID)
	if err == nil {
		err = validate(current)
	}
	return current, err
}

func (s *ProcessStorage) recoverMemoryVersion(ctx context.Context, directory string, f memorycheckpoint.FrozenObject, r holder.Record) (holder.Record, error) {
	if !f.Versioned || r.Complete || len(r.Versions) == 0 {
		return r, nil
	}
	if len(r.Versions) != 1 {
		return r, holder.ErrConflict
	}
	output := r.Versions[0]
	if output.CheckpointID != f.Descriptor.CheckpointID || output.Path != filepath.Join("memory", "diffs", output.DiffID+".diff") {
		return r, holder.ErrConflict
	}
	key, err := s.memoryKey()
	if err != nil {
		return r, err
	}
	if key != nil {
		defer clear(key[:])
	}
	view, err := diffstore.OpenExport(ctx, filepath.Join(directory, output.Path), output.CheckpointID, key)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, diffstore.ErrNotExist) {
		return r, nil
	}
	if err != nil {
		return r, err
	}
	info := view.Info()
	version := memorycheckpoint.MemoryVersion{Version: 1, MemoryID: r.ID, CheckpointID: output.CheckpointID, DiffID: output.DiffID, Generation: view.FrozenGeneration(), Size: view.Size(), BaseID: memoryBaseID(f.Baseline)}
	err = errors.Join(view.Close(), ctx.Err())
	if err != nil {
		return r, err
	}
	if version.Validate() != nil || info.DiffID != output.DiffID || info.BaseID != version.BaseID || version.Size != f.Descriptor.Size || s.LocalRequired() && !info.Encrypted {
		return r, holder.ErrConflict
	}
	evidence, err := json.Marshal(version)
	if err != nil {
		return r, err
	}
	records, err := holder.NewStore(directory)
	if err != nil {
		return r, err
	}
	if err = records.Commit(r.ID, r.Owner, holder.Completion{Ref: version.Ref(), Evidence: evidence}); err != nil {
		return r, err
	}
	return records.Read(r.ID)
}

// MemoryCheckpointLocal supplies the projection-preserving local opener for
// direct memorycheckpoint.OpenObject users. OpenSnapshot additionally collapses
// completed history to its cumulative named root.
func (s *ProcessStorage) MemoryCheckpointLocal(directory string, d memorycheckpoint.Descriptor) holder.LocalOpener {
	return func(ctx context.Context, r holder.Record) (fetch.Stream, error) {
		resolved, err := memorycheckpoint.ResolveDescriptor(directory, d)
		if err != nil {
			return nil, err
		}
		open := func(ctx context.Context, raw string) (fetch.Stream, error) {
			ref, err := manifest.ParseRef(raw)
			if err != nil || ref.Scheme != manifest.RefSchemeFile || ref.Digest == "" {
				return nil, holder.ErrConflict
			}
			p, err := manifest.RefLocations(nil).ResolveFile(ref, directory)
			if err != nil {
				return nil, err
			}
			return s.OpenFileWithLocations(ctx, p, ref, nil)
		}
		return s.projectedMemoryLocal(directory, resolved, open)(ctx, r)
	}
}
