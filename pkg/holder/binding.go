package holder

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"golang.org/x/sys/unix"
)

// Binding is the directory's trusted routing context. Aliases and endpoints
// only locate it; the random identity, customer key identity and once-bound
// authenticated scope decide whether an object can be reused.
type Binding struct {
	ID       string `json:"id"`
	KeyID    string `json:"key_id"`
	Endpoint string `json:"endpoint"`
	Scope    string `json:"scope,omitempty"`
}
type bindingIndex struct {
	Version    int                `json:"version"`
	Generation string             `json:"generation"`
	SandboxID  string             `json:"sandbox_id,omitempty"`
	Aliases    map[string]Binding `json:"aliases"`
}

// Sandbox records the directory's business namespace for subsequent publish
// reports. It is neither an object owner CID nor evidence of source identity.
func (s *Store) Sandbox(id string) (string, error) {
	if id == "" {
		index, err := s.readBindings()
		return index.SandboxID, err
	}
	var result string
	err := s.gate(func() error {
		index, err := s.readBindings()
		if err != nil {
			return err
		}
		if index.SandboxID != "" && id != "" && index.SandboxID != id {
			return ErrConflict
		}
		result = index.SandboxID
		if result == "" && id != "" {
			index.SandboxID = id
			result = id
			return s.writeBindings(index)
		}
		return nil
	})
	return result, err
}

func (s *Store) readBindings() (bindingIndex, error) {
	f, err := os.OpenFile(filepath.Join(s.records, "sources.index"), os.O_RDONLY|unix.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) {
		return bindingIndex{Version: Version, Aliases: map[string]Binding{}}, nil
	}
	if err != nil {
		return bindingIndex{}, err
	}
	defer f.Close()
	var index bindingIndex
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	if err = d.Decode(&index); err != nil {
		return index, err
	}
	if d.Decode(new(any)) != io.EOF || index.Version != Version || index.Aliases == nil {
		return index, ErrProtocol
	}
	for _, b := range index.Aliases {
		if !resource.ValidClientID(b.ID) || b.KeyID == "" || b.Endpoint == "" {
			return index, ErrProtocol
		}
	}
	return index, nil
}
func (s *Store) writeBindings(index bindingIndex) error {
	b, err := json.Marshal(index)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(s.records, ".sources-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(b)
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), filepath.Join(s.records, "sources.index"))
}
func (s *Store) Binding(alias, endpoint, keyID string, create bool) (Binding, error) {
	var result Binding
	err := s.gate(func() error {
		index, err := s.readBindings()
		if err != nil {
			return err
		}
		if b, ok := index.Aliases[alias]; ok {
			if b.KeyID != keyID || endpoint != "" && b.Endpoint != endpoint {
				return ErrConflict
			}
			result = b
			return nil
		}
		for _, b := range index.Aliases {
			if alias == "b"+b.ID {
				if b.KeyID != keyID {
					return ErrConflict
				}
				result = b
				return nil
			}
		}
		if !create || endpoint == "" || keyID == "" {
			return ErrUnavailable
		}
		// Aliases in this trusted directory may share one upstream binding.
		// A separately created directory still receives a fresh identity.
		for _, b := range index.Aliases {
			if endpoint != "fd" && b.Endpoint == endpoint && b.KeyID == keyID {
				result = b
				index.Aliases[alias] = b
				return s.writeBindings(index)
			}
		}
		id, err := resource.NewClientID()
		if err != nil {
			return err
		}
		result = Binding{ID: id, KeyID: keyID, Endpoint: endpoint}
		if index.Generation == "" {
			index.Generation = id
		}
		index.Aliases[alias] = result
		return s.writeBindings(index)
	})
	return result, err
}

// Bindings returns an immutable routing snapshot. Object progress is always
// re-read from its own authoritative record, never stored in this index.
func (s *Store) Bindings() (string, map[string]Binding, error) {
	index, err := s.readBindings()
	return index.Generation, index.Aliases, err
}
func (s *Store) BindSourceScope(id, scope string) error {
	if scope == "" {
		return ErrProtocol
	}
	return s.gate(func() error {
		index, err := s.readBindings()
		if err != nil {
			return err
		}
		found, changed := false, false
		for alias, b := range index.Aliases {
			if b.ID != id {
				continue
			}
			found = true
			if b.Scope != "" && b.Scope != scope {
				return ErrConflict
			}
			changed = changed || b.Scope != scope
			b.Scope = scope
			index.Aliases[alias] = b
		}
		if !found {
			return ErrUnavailable
		}
		if !changed {
			return nil
		}
		return s.writeBindings(index)
	})
}
