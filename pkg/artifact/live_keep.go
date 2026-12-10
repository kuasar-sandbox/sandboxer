package artifact

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
)

// retainLive follows one already-recorded binding. A keep plan must not dial a
// source, adopt an orphan or turn an unfinished layer into a complete file.
func (k *checkpointKeep) retainLive(ref manifest.Ref, scope publishScope) (string, error) {
	access := scope.liveAccess
	if access == nil {
		access = k.p.storage
	}
	name := access.liveSourceName(ref)
	directory := scope.relativeDir
	var record liveOwnerRecord
	var id string
	owner := access.liveOwner
	if borrowed := access.liveBorrowed[name]; borrowed != nil {
		owner = borrowed
	}
	if owner != nil {
		if err := owner.refresh(); err != nil {
			return "", err
		}
		owner.mu.Lock()
		id = owner.record.Aliases[name]
		if id != "" {
			directory = filepath.Dir(owner.directory)
			key := liveObjectKey(id, ref)
			record.KeyID = owner.record.KeyID
			record.Version = owner.record.Version
			record.Entries = map[string]*liveEntryRecord{}
			if entry := owner.record.Entries[key]; entry != nil {
				copy := *entry
				if entry.Received != nil {
					received := *entry.Received
					copy.Received = &received
				}
				record.Entries[key] = &copy
			}
		}
		owner.mu.Unlock()
	}
	if id == "" {
		var imported *liveImport
		if access.liveImports != nil {
			access.liveImports.mu.Lock()
			item, found := access.liveImports.index[name]
			access.liveImports.mu.Unlock()
			if found {
				imported = &item
			}
		}
		if imported == nil {
			imports, err := readLiveImports(directory)
			if err != nil && !os.IsNotExist(err) {
				return "", err
			}
			if item, found := imports[name]; found {
				imported = &item
			}
		}
		if imported != nil {
			directory = imported.Directory
		}
		var err error
		record, err = readLiveOwnerRecord(directory)
		if err != nil {
			return "", fmt.Errorf("Live retained source %q: %w", name, err)
		}
		id = record.Aliases[name]
		if imported != nil && (record.Generation != imported.Generation || id != imported.Binding) {
			return "", errors.New("Live retained source identity changed")
		}
	}
	key := liveObjectKey(id, ref)
	entry := record.Entries[key]
	if id == "" || entry == nil || entry.Binding != id || entry.Released {
		return "", fmt.Errorf("Live retained source %q has no matching object", name)
	}
	keyFn := access.CustomerKeyFunc()
	if keyFn == nil {
		return "", errors.New("Live retained source requires customer key")
	}
	customerKey, err := keyFn()
	if err != nil {
		return "", err
	}
	defer clear(customerKey[:])
	if record.KeyID != liveKeyID(customerKey) {
		return "", errors.New("Live retained source key mismatch")
	}
	if entry.Received != nil {
		if err := VerifyLiveReuse(*entry.Received, ref, customerKey); err != nil {
			return "", err
		}
		local, err := manifest.ParseRef(entry.Received.LocalRef)
		if err != nil {
			return "", err
		}
		path := local.Path
		if !filepath.IsAbs(path) {
			if record.Version == 1 || entry.Legacy {
				path = filepath.Join(directory, ".live", path)
			} else {
				path = filepath.Join(directory, path)
			}
		}
		info, err := os.Lstat(path)
		if err != nil {
			return "", err
		}
		if !info.Mode().IsRegular() {
			return "", errors.New("Live completed carrier is not a regular file")
		}
	} else if entry.Input != ref.Service().String() {
		return "", errors.New("Live retained pending constraint mismatch")
	}
	if k.sourceDirectories == nil {
		k.sourceDirectories = map[string]bool{}
	}
	k.sourceDirectories[directory] = true
	if k.liveEntries == nil {
		k.liveEntries = map[string]map[string]bool{}
	}
	if k.liveEntries[directory] == nil {
		k.liveEntries[directory] = map[string]bool{}
	}
	k.liveEntries[directory][key] = true
	ref.Source = "b" + id
	return ref.String(), nil
}
