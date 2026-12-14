package artifact

import (
	"context"
	"errors"
	"fmt"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

// DiffCheckpointRef is a stable, exact disk/version identity. Deletion never
// re-resolves a capture name after the set has been selected.
type CheckpointRef = ctl.CheckpointRef
type DiffCheckpointRef = CheckpointRef

// PinnedDiffCheckpoints holds all source versions before a restore acquires a
// target writer. Views are sequential sparse sources, not active BlockCOWs.
type PinnedDiffCheckpoints struct {
	Directory string
	Group     *checkpoint.Manifest
	groupPin  io.Closer
	Root      *diffstore.View
	Disks     map[string]*diffstore.View
	Refs      []DiffCheckpointRef
	identity  os.FileInfo
	payloads  sync.Map // *diffstore.View -> *pinnedPayload, scoped to this pin set
	once      sync.Once
	err       error
}

func (p *PinnedDiffCheckpoints) Close() error {
	if p == nil {
		return nil
	}
	p.once.Do(func() {
		for _, view := range p.Disks {
			p.err = errors.Join(p.err, view.Close())
		}
		if p.Root != nil {
			p.err = errors.Join(p.err, p.Root.Close())
		}
		if p.groupPin != nil {
			p.err = errors.Join(p.err, p.groupPin.Close())
		}
	})
	return p.err
}

func (s *ProcessStorage) PinDiffCheckpoints(ctx context.Context, directory string, cp *sandboxfile.Checkpoint) (*PinnedDiffCheckpoints, error) {
	return s.pinDiffCheckpoints(ctx, directory, cp, nil)
}

// A disk export needs the same group protection as a restore, but must not
// open the root or wait for unrelated members to become readable.
func (s *ProcessStorage) pinDiffCheckpoints(ctx context.Context, directory string, cp *sandboxfile.Checkpoint, selected *sandboxfile.CheckpointNamedDisk) (_ *PinnedDiffCheckpoints, retErr error) {
	if s == nil || cp == nil {
		return nil, errors.New("checkpoint: storage and metadata are required")
	}
	dir, err := filepath.Abs(directory)
	if err != nil {
		return nil, err
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, err
	}
	identity, err := os.Stat(dir)
	if err != nil {
		return nil, err
	}
	if !identity.IsDir() {
		return nil, errors.New("checkpoint source is not a directory")
	}
	p := &PinnedDiffCheckpoints{Directory: dir, identity: identity, Disks: make(map[string]*diffstore.View)}
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, p.Close())
		}
	}()
	if cp.Holder != "" {
		store, err := holder.NewStore(dir)
		if err != nil {
			return nil, err
		}
		opening, err := store.PinOpening()
		if err != nil {
			return nil, err
		}
		defer func() { retErr = errors.Join(retErr, opening.Close()) }()
		p.groupPin, _, err = store.Protect(cp.Holder)
		if err != nil {
			return nil, err
		}
		g, _, err := checkpoint.Read(dir, cp.Holder)
		if err != nil {
			return nil, err
		}
		if g.CheckpointID != cp.CheckpointID || g.Generation != cp.Generation || g.Disks[0].Info.DiffID != cp.Root.DiffID {
			return nil, holder.ErrConflict
		}
		p.Group = &g
	}
	open := func(id, name string) (*diffstore.View, error) {
		var v *diffstore.View
		var err error
		if p.Group != nil {
			d, e := p.Group.DiskByID(id)
			if e != nil || d.Name != name {
				return nil, holder.ErrConflict
			}
			v, err = s.openCheckpointMember(ctx, dir, *p.Group, d)
		} else {
			v, err = s.openCheckpointVersion(ctx, dir, cp.CheckpointID, id)
		}
		if err == nil {
			p.Refs = append(p.Refs, DiffCheckpointRef{DiffID: id, ID: cp.CheckpointID})
		}
		return v, err
	}
	disks := cp.Disks
	if selected != nil {
		disks = []sandboxfile.CheckpointNamedDisk{*selected}
	} else {
		p.Root, err = open(cp.Root.DiffID, "root")
		if err != nil {
			return nil, err
		}
	}
	for _, disk := range disks {
		if _, exists := p.Disks[disk.Name]; exists {
			return nil, errors.New("checkpoint duplicate disk name")
		}
		if cp.Version >= 2 && disk.DiffID == "" {
			continue
		}
		view, err := open(disk.DiffID, disk.Name)
		if err != nil {
			return nil, err
		}
		p.Disks[disk.Name] = view
	}
	if selected == nil && p.Group != nil && len(p.Group.Disks) != len(p.Refs) {
		return nil, holder.ErrConflict
	}
	return p, nil
}

func (s *ProcessStorage) openCheckpointVersion(ctx context.Context, directory, checkpointID, id string) (*diffstore.View, error) {
	var key *[32]byte
	if s.LocalCodec() != nil {
		k, err := s.CustomerKeyFunc()()
		if err != nil {
			return nil, err
		}
		key = &k
		defer clear(k[:])
	}
	path, err := checkpointDiffPath(directory, id)
	if err != nil {
		return nil, err
	}
	view, err := diffstore.OpenExport(ctx, path, checkpointID, key)
	if err != nil {
		return nil, err
	}
	if view.Info().DiffID != id {
		return nil, errors.Join(errors.New("checkpoint DiffID does not match its carrier"), view.Close())
	}
	if s.LocalRequired() && !view.Info().Encrypted {
		return nil, errors.Join(diffstore.ErrPlaintextForbidden, view.Close())
	}
	return view, nil
}

func checkpointDiffPath(directory, id string) (string, error) {
	if id == "" || id == "." || id == ".." || strings.ContainsAny(id, "/\\") || len(id) > 128 {
		return "", errors.New("checkpoint invalid DiffID")
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return "", errors.New("checkpoint invalid DiffID")
		}
	}
	path := filepath.Join(directory, "diffs", id+".diff")
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", errors.New("checkpoint DIFF is not a regular file")
	}
	return path, nil
}

func (s *ProcessStorage) ListDiffCheckpoints(ctx context.Context, directory string) (_ []DiffCheckpointRef, retErr error) {
	owner, err := diffstore.LockDirectory(directory)
	if err != nil {
		return nil, err
	}
	defer func() { retErr = errors.Join(retErr, owner.Close()) }()
	return listDirectoryDiffCheckpoints(ctx, owner.Directory)
}

func listDirectoryDiffCheckpoints(ctx context.Context, directory string) ([]DiffCheckpointRef, error) {
	entries, err := os.ReadDir(filepath.Join(directory, "diffs"))
	if err != nil {
		return nil, err
	}
	refs := make([]DiffCheckpointRef, 0)
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !strings.HasSuffix(entry.Name(), ".diff") || strings.HasPrefix(entry.Name(), ".claim-") {
			continue
		}
		id := strings.TrimSuffix(entry.Name(), ".diff")
		path, err := checkpointDiffPath(directory, id)
		if err != nil {
			return nil, err
		}
		ordinary, err := diffstore.IsSingleLayer(path)
		if err != nil {
			return nil, err
		}
		if ordinary {
			continue
		}
		store, err := diffstore.OpenMetadata(path)
		if err != nil {
			return nil, err
		}
		ids, listErr := store.ListCheckpoints(ctx)
		if errors.Is(listErr, diffstore.ErrRetired) {
			listErr = nil
		}
		if store.Info().DiffID != id {
			listErr = errors.Join(listErr, errors.New("checkpoint DiffID mismatch"))
		}
		if err := errors.Join(listErr, store.Close()); err != nil {
			return nil, err
		}
		for _, checkpoint := range ids {
			refs = append(refs, DiffCheckpointRef{DiffID: id, ID: checkpoint})
		}
	}
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].DiffID == refs[j].DiffID {
			return refs[i].ID < refs[j].ID
		}
		return refs[i].DiffID < refs[j].DiffID
	})
	return refs, nil
}

func (s *ProcessStorage) DeleteDiffCheckpoint(ctx context.Context, directory string, ref DiffCheckpointRef, roots ...Checkpoint) error {
	if len(roots) != 1 {
		return errors.New("checkpoint deletion requires an explicit complete retention set")
	}
	c := roots[0]
	c.Directory = directory
	return s.DeleteCheckpoints(ctx, c, []CheckpointRef{ref}, nil)
}

func deleteDirectoryDiffCheckpoints(ctx context.Context, directory string, refs []DiffCheckpointRef) error {
	grouped := make(map[string][]string)
	for _, ref := range refs {
		if err := sandboxfile.ValidateCheckpointID(ref.ID); err != nil {
			return err
		}
		grouped[ref.DiffID] = append(grouped[ref.DiffID], ref.ID)
	}
	var result error
	for id, ids := range grouped {
		if err := ctx.Err(); err != nil {
			return errors.Join(result, err)
		}
		path, err := checkpointDiffPath(directory, id)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			result = errors.Join(result, err)
			continue
		}
		store, err := diffstore.OpenMetadata(path)
		if err != nil {
			result = errors.Join(result, err)
			continue
		}
		if store.Info().DiffID != id {
			err = errors.New("checkpoint DiffID mismatch")
		} else {
			err = store.DeleteCheckpoints(ctx, ids)
		}
		if errors.Is(err, diffstore.ErrRetired) {
			err = nil
		}
		result = errors.Join(result, err, store.Close())
	}
	return result
}

// FrozenIDs selects only immutable group metadata. It never opens an active
// DIFF; callers must still acquire and verify the complete writer set at takeover.
func (p *PinnedDiffCheckpoints) FrozenIDs(directory string, cfg *config.PortableSandboxConfig) ([]string, error) {
	if p == nil || p.Group == nil || cfg == nil || !cfg.IsCheckpoint() {
		return nil, holder.ErrConflict
	}
	physical, err := filepath.EvalSymlinks(directory)
	if err != nil {
		return nil, err
	}
	if physical != p.Directory {
		return nil, nil
	}
	current, err := os.Stat(physical)
	if err != nil {
		return nil, err
	}
	if !os.SameFile(current, p.identity) {
		return nil, holder.ErrConflict
	}
	ids := make([]string, 1+len(cfg.Boot.Disks))
	for i := range ids {
		view, base := p.Root, cfg.Boot.Root
		if i > 0 {
			disk := cfg.Boot.Disks[i-1]
			if disk.Unbound() {
				continue
			}
			view, base = p.Disks[disk.Name], disk.PortableRootConfig
		}
		if view == nil {
			return nil, holder.ErrConflict
		}
		info := view.Info()
		disk, err := p.Group.DiskByID(info.DiffID)
		if err != nil {
			return nil, err
		}
		if info.BaseID != DiffCheckpointBaseID(base) || info.BaseID != disk.Info.BaseID || info.LogicalSize != disk.Info.LogicalSize {
			return nil, holder.ErrConflict
		}
		ids[i] = info.DiffID
	}
	return ids, nil
}

// ReopenIDs checks which pinned source writers still match the live epoch.
// Without the target directory owner this is only a read-only candidate query:
// it provides no stability guarantee. A caller acquiring writers must repeat
// the check with the owner held after ownership transfer; an earlier result or
// pinned Info alone is insufficient if a former owner wrote before exiting.
func (p *PinnedDiffCheckpoints) ReopenIDs(directory string, cfg *config.PortableSandboxConfig) ([]string, error) {
	if p == nil || cfg == nil || !cfg.IsCheckpoint() {
		return nil, errors.New("checkpoint reopen requires pinned source and checkpoint graph")
	}
	physical, err := filepath.EvalSymlinks(directory)
	if err != nil {
		return nil, err
	}
	if physical != p.Directory {
		return nil, nil
	}
	current, err := os.Stat(physical)
	if err != nil {
		return nil, err
	}
	if !os.SameFile(current, p.identity) {
		return nil, errors.New("checkpoint source directory identity changed")
	}
	if p.Group != nil {
		if err := checkpoint.CheckUnclaimed(physical, p.Group.ID); err != nil {
			return nil, err
		}
	}
	if len(p.Refs) == 0 {
		return nil, errors.New("checkpoint source has no pinned identities")
	}
	ids := []string{p.Root.Info().DiffID}
	for _, disk := range cfg.Boot.Disks {
		if disk.Unbound() {
			ids = append(ids, "")
			continue
		}
		view := p.Disks[disk.Name]
		if view == nil {
			return nil, errors.New("checkpoint pinned disk missing")
		}
		ids = append(ids, view.Info().DiffID)
	}
	unchanged := true
	for i, id := range ids {
		if id == "" {
			continue
		}
		path, err := checkpointDiffPath(directory, id)
		if err != nil {
			return nil, err
		}
		info, err := diffstore.Probe(path)
		if err != nil {
			return nil, err
		}
		view := p.Root
		base := cfg.Boot.Root
		if i > 0 {
			disk := cfg.Boot.Disks[i-1]
			view = p.Disks[disk.Name]
			base = disk.PortableRootConfig
		}
		if info.DiffID != id || info.BaseID != DiffCheckpointBaseID(base) || info.LogicalSize != view.Info().LogicalSize {
			return nil, errors.New("checkpoint disk identity/capacity/base mismatch")
		}
		if info.CurrentCheckpoint != p.Refs[0].ID {
			unchanged = false
		}
	}
	if !unchanged {
		return nil, nil
	}
	return ids, nil
}

func cleanupDiffVersionSet(ctx context.Context, directory string, keep map[string]map[string]bool, active ...map[string]bool) error {
	entries, err := os.ReadDir(filepath.Join(directory, "diffs"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	type candidate struct {
		id, path string
		remove   []string
	}
	var plans []candidate
	found := map[string]bool{}
	// Validate the complete selected keep set before the first mutation.
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".diff") {
			continue
		}
		if len(active) != 0 && active[0]["file:"+entry.Name()] {
			found["file:"+entry.Name()] = true
			continue
		}
		id := strings.TrimSuffix(entry.Name(), ".diff")
		if len(active) > 1 && active[1][id] {
			found[id] = true
			continue
		}
		path, err := checkpointDiffPath(directory, id)
		if err != nil {
			return err
		}
		ordinary, err := diffstore.IsSingleLayer(path)
		if err != nil {
			return err
		}
		if ordinary {
			if len(keep[id]) != 0 {
				return errors.New("checkpoint retention refers to ordinary DIFF")
			}
			// Ordinary retained writers have no version names. Their lifetime
			// belongs to current-state/BaseDir management, not version GC.
			continue
		}
		meta, err := diffstore.OpenMetadata(path)
		if err != nil {
			return err
		}
		ids, listErr := meta.ListCheckpoints(ctx)
		isActive := len(active) != 0 && active[0][id]
		if errors.Is(listErr, diffstore.ErrRetired) && len(keep[id]) == 0 && !isActive {
			listErr = nil
		}
		if meta.Info().DiffID != id {
			listErr = errors.Join(listErr, errors.New("checkpoint DIFF identity differs from its filename"))
		}
		err = errors.Join(listErr, meta.Close())
		if err != nil {
			return err
		}
		existing := map[string]bool{}
		plan := candidate{id: id, path: path}
		for _, cp := range ids {
			existing[cp] = true
			if !keep[id][cp] {
				plan.remove = append(plan.remove, cp)
			}
		}
		for cp := range keep[id] {
			if !existing[cp] {
				return fmt.Errorf("checkpoint retained version %s/%s is missing", id, cp)
			}
		}
		found[id] = true
		// Validate identity and all retained versions even for active disks.
		// Partial Reset versions remain parent-owned until exact online cleanup
		// or parent deletion; unrelated source cleanup cannot discard them.
		if isActive {
			continue
		}
		plans = append(plans, plan)
	}
	for id := range keep {
		if !found[id] {
			return fmt.Errorf("checkpoint retained DIFF %s is missing", id)
		}
	}
	if len(active) != 0 {
		for id := range active[0] {
			if !found[id] {
				return fmt.Errorf("current DIFF %s is missing", id)
			}
		}
	}
	for _, plan := range plans {
		if err := ctx.Err(); err != nil {
			return err
		}
		meta, err := diffstore.OpenMetadata(plan.path)
		if err != nil {
			return err
		}
		if len(keep[plan.id]) == 0 {
			err = meta.Retire(ctx)
		} else if len(plan.remove) > 0 {
			err = meta.DeleteCheckpoints(ctx, plan.remove)
		}
		if err = errors.Join(err, meta.Close()); err != nil {
			return err
		}
	}
	return nil
}
