package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
)

type liveImport struct {
	Directory  string `json:"directory"`
	Generation string `json:"generation"`
	Binding    string `json:"binding"`
}

type liveImportResolver struct {
	mu      sync.Mutex
	storage *ProcessStorage
	index   map[string]liveImport
	opened  map[string]*liveImportedOwner
	closed  bool
}

type liveImportedOwner struct {
	ready chan struct{}
	owner *LiveOwner
	err   error
}

func readLiveImports(directory string) (map[string]liveImport, error) {
	file, err := os.Open(filepath.Join(directory, ".live", "imports.json"))
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(file, config.MaxPortableConfigBytes+1))
	err = errors.Join(err, file.Close())
	if err != nil {
		return nil, err
	}
	if len(data) > config.MaxPortableConfigBytes {
		return nil, errors.New("Live import index exceeds size limit")
	}
	var index map[string]liveImport
	if err := strictLiveJSON(data, &index); err != nil {
		return nil, err
	}
	if index == nil {
		return nil, errors.New("null Live import index")
	}
	for name, item := range index {
		if name != "b"+item.Binding || !manifest.ValidLiveSourceName(name) || !filepath.IsAbs(item.Directory) || item.Generation == "" {
			return nil, errors.New("invalid Live import identity")
		}
	}
	return index, nil
}

func (r *liveImportResolver) open(ctx context.Context, name string) (*LiveOwner, bool, error) {
	if r == nil {
		return nil, false, nil
	}
	r.mu.Lock()
	item, known := r.index[name]
	if !known {
		r.mu.Unlock()
		return nil, false, nil
	}
	if r.closed {
		r.mu.Unlock()
		return nil, true, os.ErrClosed
	}
	key := item.Directory + "\x00" + item.Generation
	opened := r.opened[key]
	if opened == nil {
		opened = &liveImportedOwner{ready: make(chan struct{})}
		r.opened[key] = opened
		go func() {
			owner, err := r.storage.OpenLiveCheckpoint(context.Background(), item.Directory)
			if err == nil && owner.record.Generation != item.Generation {
				owner.Close()
				owner = nil
				err = errors.New("Live imported checkpoint generation changed")
			}
			opened.owner, opened.err = owner, err
			close(opened.ready)
		}()
	}
	r.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, true, ctx.Err()
	case <-opened.ready:
	}
	if opened.err != nil {
		return nil, true, opened.err
	}
	opened.owner.mu.Lock()
	binding := opened.owner.record.Aliases[name]
	opened.owner.mu.Unlock()
	if binding != item.Binding {
		return nil, true, errors.New("Live imported source binding changed")
	}
	return opened.owner, true, nil
}

func (r *liveImportResolver) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	r.closed = true
	var opened []*liveImportedOwner
	for _, o := range r.opened {
		opened = append(opened, o)
	}
	r.mu.Unlock()
	var err error
	for _, o := range opened {
		<-o.ready
		if o.owner != nil {
			err = errors.Join(err, o.owner.Close())
		}
	}
	return err
}

// RetainLiveAccess records exact source dependencies in the receiving instance's
// existing checkpoint ownership domain. It copies no carrier and adds no Sync.
// Private routing names are immutable binding IDs, so a later operation cannot
// reinterpret a retained checkpoint by reusing a human source alias.
func (s *ProcessStorage) RetainLiveAccess(owner *diffstore.DirectoryOwner) error {
	if s == nil || owner == nil {
		return errors.New("retaining Live access requires the checkpoint directory owner")
	}
	imports := map[string]liveImport{}
	for name, o := range s.liveBorrowed {
		if sameCheckpointDirectory(filepath.Dir(o.directory), owner.Directory) {
			continue
		}
		o.mu.Lock()
		id := o.record.Aliases[name]
		if binding := o.record.Bindings[id]; binding != nil && binding.Scope != "" {
			imports["b"+id] = liveImport{Directory: filepath.Dir(o.directory), Generation: o.record.Generation, Binding: id}
		}
		o.mu.Unlock()
	}
	if s.liveImports != nil {
		s.liveImports.mu.Lock()
		for name, item := range s.liveImports.index {
			imports[name] = item
		}
		s.liveImports.mu.Unlock()
	}
	if o := s.liveOwner; o != nil && !sameCheckpointDirectory(filepath.Dir(o.directory), owner.Directory) {
		o.mu.Lock()
		for id, binding := range o.record.Bindings {
			if binding.Scope != "" {
				imports["b"+id] = liveImport{Directory: filepath.Dir(o.directory), Generation: o.record.Generation, Binding: id}
			}
		}
		o.mu.Unlock()
	}
	if len(imports) == 0 {
		return nil
	}
	prior, err := readLiveImports(owner.Directory)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	for name, item := range prior {
		if next, ok := imports[name]; ok && next != item {
			return fmt.Errorf("Live retained binding %q changed", name)
		}
		imports[name] = item
	}
	directory := filepath.Join(owner.Directory, ".live")
	if err := os.MkdirAll(directory, 0700); err != nil {
		return err
	}
	return writeLiveMetadata(directory, "imports.json", imports)
}

func writeLiveMetadata(directory, name string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if len(data) > config.MaxPortableConfigBytes {
		return errors.New("Live metadata exceeds size limit")
	}
	file, err := os.CreateTemp(directory, ".binding-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := file.Write(data)
	if err = errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), filepath.Join(directory, name))
}

type liveAccessClosers []io.Closer

func (c liveAccessClosers) Close() error {
	var err error
	for i := len(c) - 1; i >= 0; i-- {
		err = errors.Join(err, c[i].Close())
	}
	return err
}
