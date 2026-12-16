package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

type CheckpointDiskFiles struct{ Data, Lock, Dirty *os.File }
type CheckpointInputs struct {
	Directory *os.File
	Disks     map[string]CheckpointDiskFiles
	Memory    *os.File
}

type checkpointInputOwner struct {
	mu        sync.Mutex
	directory *diffstore.DirectoryOwner
	remaining int
}

func (o *checkpointInputOwner) release() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.remaining--
	if o.remaining == 0 && o.directory != nil {
		return o.directory.Close()
	}
	return nil
}

type checkpointDiskStream struct {
	sparse.Source
	once  sync.Once
	close func() error
	err   error
}

func (s *checkpointDiskStream) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	if src, ok := s.Source.(interface {
		RunAtContext(context.Context, uint64, uint64) (sparse.Run, error)
	}); ok {
		return src.RunAtContext(ctx, off, limit)
	}
	return s.RunAt(off, limit)
}

func (s *checkpointDiskStream) Close() error { s.once.Do(func() { s.err = s.close() }); return s.err }

func matchesDiskVersion(view *diffstore.View, d checkpoint.Disk, generation uint64) bool {
	info := view.Info()
	return view.FrozenGeneration() == generation && info.DiffID == d.Info.DiffID && info.BaseID == d.Info.BaseID &&
		info.LogicalSize == d.Info.LogicalSize && info.Encrypted == d.Info.Encrypted
}

func verifyDiskCoverage(ctx context.Context, frozen []byte, disk interface {
	PresenceBitmap(context.Context) ([]byte, error)
}) error {
	covered, err := disk.PresenceBitmap(ctx)
	if err != nil {
		return err
	}
	if len(frozen) == 0 || !bytes.Equal(frozen, covered) {
		return holder.ErrConflict
	}
	return nil
}

func (s *ProcessStorage) checkpointDiskLocal(directory string, g checkpoint.Manifest, d checkpoint.Disk) holder.LocalOpener {
	return func(ctx context.Context, r holder.Record) (fetch.Stream, error) {
		v, err := g.ReadVersion(d, r)
		if err != nil {
			return nil, err
		}
		view, err := s.openCheckpointVersion(ctx, directory, g.CheckpointID, d.Info.DiffID)
		if err != nil {
			return nil, err
		}
		if !matchesDiskVersion(view, d, v.Generation) {
			return nil, errors.Join(holder.ErrConflict, view.Close())
		}
		return view, nil
	}
}
func (s *ProcessStorage) recoverCheckpointDisk(ctx context.Context, directory string, g checkpoint.Manifest, d checkpoint.Disk, r holder.Record) (holder.Record, error) {
	if r.ID != d.ID || r.Origin.Kind != "disk" || r.Origin.Ref != g.ID || r.Origin.Binding != g.CheckpointID {
		return r, holder.ErrConflict
	}
	if r.Complete {
		return r, nil
	}
	view, err := s.openCheckpointVersion(ctx, directory, g.CheckpointID, d.Info.DiffID)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, diffstore.ErrNotExist) {
		return r, nil
	}
	if err != nil {
		return r, err
	}
	defer view.Close()
	info, generation := view.Info(), view.FrozenGeneration()
	if !matchesDiskVersion(view, d, d.Generation) {
		return r, holder.ErrConflict
	}
	v := checkpoint.DiskVersion{Version: 1, GroupID: g.ID, DiffID: info.DiffID, CheckpointID: g.CheckpointID, Generation: generation}
	evidence, _ := json.Marshal(v)
	store, err := holder.NewStore(directory)
	if err != nil {
		return r, err
	}
	if err = store.Commit(r.ID, r.Owner, holder.Completion{Ref: v.Ref(), Evidence: evidence}); err != nil {
		return r, err
	}
	return store.Read(r.ID)
}

// HolderCheckpointTasks adopts every pending writer before returning. A caller
// may publish Ready only after all tasks have been built and the process detached.
// The returned closer covers failures before Runtime assumes source ownership.
func (s *ProcessStorage) HolderCheckpointTasks(ctx context.Context, directory, groupID, owner, mode string, inputs CheckpointInputs) (_ []holder.Task, cleanup func() error, retErr error) {
	g, _, err := checkpoint.Read(directory, groupID)
	if err != nil {
		return nil, nil, err
	}
	if err = g.EnsureMembers(directory); err != nil {
		return nil, nil, err
	}
	store, err := holder.NewStore(directory)
	if err != nil {
		return nil, nil, err
	}
	protection, _, err := store.Protect(g.ID)
	if err != nil {
		return nil, nil, err
	}
	var streams []*checkpointDiskStream
	var sources []*live.SwitchingSource
	var directoryOwner *checkpointInputOwner
	var once sync.Once
	var closeErr error
	cleanup = func() error {
		once.Do(func() {
			for _, source := range sources {
				closeErr = errors.Join(closeErr, source.Close())
				source.WaitClosed()
			}
			for _, stream := range streams {
				closeErr = errors.Join(closeErr, stream.Close())
			}
			if directoryOwner != nil && directoryOwner.directory != nil {
				closeErr = errors.Join(closeErr, directoryOwner.directory.Close())
			}
			closeErr = errors.Join(closeErr, protection.Close())
		})
		return closeErr
	}
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, cleanup())
		}
	}()
	records := make([]holder.Record, len(g.Disks))
	pending := 0
	for i, d := range g.Disks {
		r, err := store.Read(d.ID)
		if err != nil {
			return nil, cleanup, err
		}
		r, err = s.recoverCheckpointDisk(ctx, directory, g, d, r)
		if err != nil {
			return nil, cleanup, err
		}
		records[i] = r
		if !r.Complete {
			pending++
		}
	}
	if pending != 0 {
		process, err := resource.IdentifyProcess(os.Getpid())
		if err != nil {
			return nil, cleanup, err
		}
		if process.BootID != g.Producer.BootID {
			return nil, cleanup, holder.ErrUnavailable
		}
		adopted, err := diffstore.AdoptDirectory(directory, g.DirectoryIdentity, inputs.Directory)
		if err != nil {
			return nil, cleanup, err
		}
		directoryOwner = &checkpointInputOwner{directory: adopted, remaining: pending}
	}
	key, err := s.memoryKey()
	if err != nil {
		return nil, cleanup, err
	}
	if key != nil {
		defer clear(key[:])
	}
	var tasks []holder.Task
	for i, d := range g.Disks {
		r := records[i]
		r.Owner = owner
		if !r.Complete {
			r.Provider = nil
		}
		local := s.checkpointDiskLocal(directory, g, d)
		task := holder.Task{Record: r, Local: local, Cleanup: store.CleanupOwned}
		if r.Complete {
			task.Prepare = func(ctx context.Context) (fetch.Stream, holder.Metadata, error) {
				v, err := local(ctx, r)
				return v, *r.Metadata, err
			}
			task.Save = func(context.Context, sparse.Source, holder.Record) (holder.Completion, fetch.Stream, error) {
				return holder.Completion{}, nil, holder.ErrConflict
			}
			tasks = append(tasks, task)
			continue
		}
		files, ok := inputs.Disks[d.Info.DiffID]
		if !ok {
			return nil, cleanup, holder.ErrUnavailable
		}
		if err = d.Data.VerifyInode(files.Data); err != nil {
			return nil, cleanup, err
		}
		if d.Dirty.Inode == 0 {
			if files.Dirty != nil {
				return nil, cleanup, holder.ErrConflict
			}
		} else if err = d.Dirty.Verify(files.Dirty); err != nil {
			return nil, cleanup, err
		}
		pack, err := diffstore.OpenFrozenPages(files.Dirty, uint64(d.Info.LogicalSize))
		if err != nil {
			return nil, cleanup, err
		}
		path := filepath.Join(directory, "diffs", d.Info.DiffID+".diff")
		writer, err := diffstore.AdoptWriter(path, files.Data, files.Lock, diffstore.Options{DiffID: d.Info.DiffID, BaseID: d.Info.BaseID, LogicalSize: d.Info.LogicalSize, Key: key, RequireEncryption: s.LocalRequired()})
		if err != nil {
			return nil, cleanup, errors.Join(err, pack.Close())
		}
		if writer.Info().Encrypted != d.Info.Encrypted {
			return nil, cleanup, errors.Join(holder.ErrConflict, writer.Close(), pack.Close())
		}
		upper, err := pack.FrozenUpper(writer)
		if err != nil {
			return nil, cleanup, errors.Join(err, writer.Close(), pack.Close())
		}
		stream := &checkpointDiskStream{Source: upper, close: func() error { return errors.Join(writer.Close(), pack.Close(), directoryOwner.release()) }}
		streams = append(streams, stream)
		// Late remote reads may outlive disk persistence. Switch their frozen
		// input to a pinned named version before publishing completion, then
		// release the writer without waiting for the Holder's outer readers.
		// Pin coverage before replay. The writer and both switching streams
		// may already refer to the named version when completion is checked.
		frozen, err := upper.PresenceBitmap(ctx)
		if err != nil {
			return nil, cleanup, err
		}
		stable, err := live.NewSwitchingDisk(stream, frozen)
		if err != nil {
			return nil, cleanup, err
		}
		sources = append(sources, stable)
		task.Prepare = func(context.Context) (fetch.Stream, holder.Metadata, error) { return stable, *r.Metadata, nil }
		task.Save = func(ctx context.Context, _ sparse.Source, record holder.Record) (holder.Completion, fetch.Stream, error) {
			// Replay is idempotent if a transient failure interrupts a batch. If the
			// name exists, the committed result is verified instead of replayed.
			view, err := writer.Export(ctx, g.CheckpointID)
			if errors.Is(err, diffstore.ErrNotExist) {
				if err = pack.Replay(ctx, writer); err != nil {
					return holder.Completion{}, nil, fmt.Errorf("checkpoint disk %s replay: %w", d.ID, err)
				}
				// A visible name can be recovered after a crash. Reject a replay
				// mismatch before making that name visible.
				if err = verifyDiskCoverage(ctx, frozen, writer); err != nil {
					return holder.Completion{}, nil, err
				}
				if err = writer.CheckpointForCapture(ctx, g.CheckpointID); err != nil {
					return holder.Completion{}, nil, fmt.Errorf("checkpoint disk %s commit named version: %w", d.ID, err)
				}
				view, err = writer.Export(ctx, g.CheckpointID)
			}
			if err != nil {
				return holder.Completion{}, nil, err
			}
			if !matchesDiskVersion(view, d, d.Generation) {
				return holder.Completion{}, nil, errors.Join(holder.ErrConflict, view.Close())
			}
			if err = verifyDiskCoverage(ctx, frozen, view); err != nil {
				return holder.Completion{}, nil, errors.Join(err, view.Close())
			}
			v := checkpoint.DiskVersion{Version: 1, GroupID: g.ID, DiffID: d.Info.DiffID, CheckpointID: g.CheckpointID, Generation: view.FrozenGeneration()}
			evidence, _ := json.Marshal(v)
			done := holder.Completion{Ref: v.Ref(), Evidence: evidence}
			candidate := record
			candidate.Complete = true
			candidate.LocalRef = done.Ref
			candidate.Evidence = done.Evidence
			fixed, err := local(ctx, candidate)
			if err != nil {
				return done, nil, errors.Join(err, view.Close())
			}
			if err = stable.SwitchLocal(view); err != nil {
				return done, nil, errors.Join(err, view.Close(), fixed.Close())
			}
			stable.WaitRemoteDrained()
			if err = stream.Close(); err != nil {
				return done, nil, errors.Join(err, fixed.Close())
			}
			return done, fixed, nil
		}
		tasks = append(tasks, task)
	}
	if g.Memory != nil {
		task, err := s.HolderMemoryTask(directory, owner, g.Memory.ID, mode, inputs.Memory)
		if err != nil {
			return nil, cleanup, err
		}
		tasks = append(tasks, task)
	}
	return tasks, cleanup, nil
}

func (s *ProcessStorage) openCheckpointMember(ctx context.Context, directory string, g checkpoint.Manifest, d checkpoint.Disk) (*diffstore.View, error) {
	store, err := holder.NewStore(directory)
	if err != nil {
		return nil, err
	}
	if err := store.RecoverCompletion(d.ID, func(r holder.Record) error {
		_, err := s.recoverCheckpointDisk(ctx, directory, g, d, r)
		return err
	}); err != nil && !errors.Is(err, holder.ErrInUse) {
		return nil, err
	}
	source, err := holder.Open(ctx, store, d.ID, s.checkpointDiskLocal(directory, g, d))
	if err != nil {
		return nil, err
	}
	info := d.Info
	info.CurrentCheckpoint = g.CheckpointID
	r, err := store.Read(d.ID)
	if err != nil {
		return nil, errors.Join(err, source.Close())
	}
	physical := uint64(0)
	if r.Complete {
		v, err := g.ReadVersion(d, r)
		if err != nil {
			return nil, errors.Join(err, source.Close())
		}
		physical = v.Generation
	}
	view, err := diffstore.NewFrozenView(source, info, g.Generation, physical)
	if err != nil {
		return nil, errors.Join(err, source.Close())
	}
	return view, nil
}

// OpenCheckpointMember opens a protected immutable Upper, locally or through its Holder.
func (s *ProcessStorage) OpenCheckpointMember(ctx context.Context, directory, groupID, diffID string) (*diffstore.View, error) {
	g, _, err := checkpoint.Read(directory, groupID)
	if err != nil {
		return nil, err
	}
	d, err := g.DiskByID(diffID)
	if err != nil {
		return nil, err
	}
	return s.openCheckpointMember(ctx, directory, g, d)
}
