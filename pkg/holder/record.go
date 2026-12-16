package holder

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"golang.org/x/sys/unix"
)

// Origin fixes the input binding. Endpoint and alias alone are never content
// identity: Live callers include the authenticated identity and scope in ID.
type Origin struct {
	Kind       string          `json:"kind"`
	Ref        string          `json:"ref"`
	Binding    string          `json:"binding,omitempty"`
	Scope      string          `json:"scope,omitempty"`
	Endpoint   string          `json:"endpoint,omitempty"`
	Descriptor json.RawMessage `json:"descriptor,omitempty"`
}

// Record is the only mutable content authority. Resource balances and release
// acknowledgements intentionally do not appear in this schema.
type Record struct {
	Version  int             `json:"version"`
	ID       string          `json:"id"`
	Owner    string          `json:"owner"`
	Origin   Origin          `json:"origin"`
	Metadata *Metadata       `json:"metadata,omitempty"`
	Provider *Provider       `json:"provider,omitempty"`
	LocalRef string          `json:"local_ref,omitempty"`
	Evidence json.RawMessage `json:"evidence,omitempty"`
	Complete bool            `json:"complete"`
	Deleting bool            `json:"deleting,omitempty"`
	Deleted  bool            `json:"deleted,omitempty"`
	// ExecutionRetired is the producer's logical execution fence. It is not
	// physical cleanup, a RAM release proof, or a resource settlement fact.
	ExecutionRetired bool `json:"execution_retired,omitempty"`
	// Workspace is exclusive to this task; Owned contains other exact local
	// paths reserved before the writer creates/installs an output. Shared
	// blobs are retained through ordinary artifact references and GC instead.
	Workspace string          `json:"workspace,omitempty"`
	Owned     []string        `json:"owned,omitempty"`
	Versions  []VersionOutput `json:"versions,omitempty"`
	Error     string          `json:"error,omitempty"`
}

func (r Record) validate() error {
	if r.Version != Version || r.ID == "" || !resource.ValidClientID(r.Owner) || r.Origin.Ref == "" {
		return ErrProtocol
	}
	if r.Origin.Kind != "memfd" && r.Origin.Kind != "live" && r.Origin.Kind != "checkpoint" && r.Origin.Kind != "disk" {
		return ErrProtocol
	}
	if r.Origin.Kind == "live" && r.Origin.Binding == "" {
		return ErrProtocol
	}
	if r.Metadata != nil {
		if err := r.Metadata.Validate(); err != nil {
			return err
		}
	}
	if r.Complete && (r.LocalRef == "" || r.Metadata == nil || r.Provider == nil || r.Provider.Peer != nil || r.Provider.Ref != r.LocalRef) {
		return ErrProtocol
	}
	if r.Deleted && !r.Deleting {
		return ErrProtocol
	}
	if r.Provider != nil && r.Provider.Peer != nil {
		if r.Provider.Ref != "@kuasar.holder."+r.Owner {
			return ErrProtocol
		}
		if err := r.Provider.Peer.Validate(); err != nil {
			return err
		}
	}
	for _, v := range r.Versions {
		if err := v.validate(); err != nil {
			return err
		}
	}
	for _, p := range append(append([]string{}, r.Owned...), r.Workspace) {
		if p != "" && !safeRelative(p) {
			return ErrProtocol
		}
	}
	return nil
}

func safeRelative(p string) bool { return p != "." && filepath.IsLocal(p) && filepath.Clean(p) == p }

type Store struct {
	Directory string
	records   string
}

func NewStore(directory string) (*Store, error) {
	if !filepath.IsAbs(directory) {
		return nil, errors.New("holder: checkpoint directory must be absolute")
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	var directoryStat unix.Stat_t
	if err := unix.Lstat(directory, &directoryStat); err != nil {
		return nil, err
	}
	if directoryStat.Mode&unix.S_IFMT != unix.S_IFDIR || directoryStat.Uid != uint32(os.Geteuid()) || directoryStat.Mode&0022 != 0 {
		return nil, errors.New("holder: checkpoint directory must be owned and not writable by others")
	}
	dir, err := filepath.EvalSymlinks(directory)
	if err != nil {
		return nil, err
	}
	records := filepath.Join(dir, ".holder")
	if err = os.Mkdir(records, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	st, err := os.Lstat(records)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
		return nil, ErrConflict
	}
	if err = unix.Lstat(records, &directoryStat); err != nil {
		return nil, err
	}
	if directoryStat.Uid != uint32(os.Geteuid()) || directoryStat.Mode&0077 != 0 {
		return nil, ErrConflict
	}
	return &Store{Directory: dir, records: records}, nil
}

func (s *Store) key(id string) string  { return fmt.Sprintf("%x", sha256.Sum256([]byte(id))) }
func (s *Store) path(id string) string { return filepath.Join(s.records, s.key(id)+".json") }

func lockFile(path string, kind int) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	if st, err := f.Stat(); err != nil || !st.Mode().IsRegular() {
		f.Close()
		return nil, ErrConflict
	}
	if err = unix.Flock(int(f.Fd()), kind); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func (s *Store) gate(fn func() error) error {
	f, err := lockFile(filepath.Join(s.records, "metadata.lock"), unix.LOCK_EX)
	if err != nil {
		return err
	}
	defer f.Close()
	return fn()
}

func (s *Store) Read(id string) (Record, error) {
	f, err := os.OpenFile(s.path(id), os.O_RDONLY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return Record{}, err
	}
	defer f.Close()
	var r Record
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	if err = d.Decode(&r); err != nil {
		return r, err
	}
	if d.Decode(new(any)) != io.EOF || r.ID != id {
		return r, ErrProtocol
	}
	return r, r.validate()
}

func (s *Store) write(r Record) error {
	if err := r.validate(); err != nil {
		return err
	}
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(s.records, ".record-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(b)
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), s.path(r.ID))
}

func sameOrigin(a, b Origin) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return bytes.Equal(x, y)
}

// Update always reloads under the common short metadata gate. A producer
// cannot use an old snapshot to overwrite a tombstone or a new owner.
func (s *Store) Update(id, owner string, change func(*Record) error) error {
	return s.gate(func() error {
		r, err := s.Read(id)
		if err != nil {
			return err
		}
		if r.Deleted {
			return ErrDeleted
		}
		if r.Deleting {
			return ErrDeleting
		}
		if r.Owner != owner {
			return ErrStale
		}
		original, err := json.Marshal(r)
		if err != nil {
			return err
		}
		before := r.Origin
		var metadata *Metadata
		if r.Metadata != nil {
			copy := *r.Metadata
			metadata = &copy
		}
		complete, localRef := r.Complete, r.LocalRef
		retired := r.ExecutionRetired
		versions := append([]VersionOutput(nil), r.Versions...)
		evidence := append(json.RawMessage(nil), r.Evidence...)
		if err = change(&r); err != nil {
			return err
		}
		if r.ID != id || r.Owner != owner || !sameOrigin(before, r.Origin) {
			return ErrConflict
		}
		if r.Deleting || r.Deleted || retired && !r.ExecutionRetired || metadata != nil && (r.Metadata == nil || *metadata != *r.Metadata) || complete && (!r.Complete || r.LocalRef != localRef || !bytes.Equal(r.Evidence, evidence)) {
			return ErrConflict
		}
		if len(r.Versions) < len(versions) || complete && len(r.Versions) != len(versions) {
			return ErrConflict
		}
		for i, v := range versions {
			if r.Versions[i] != v {
				return ErrConflict
			}
		}
		next, err := json.Marshal(r)
		if err != nil {
			return err
		}
		if bytes.Equal(original, next) {
			return nil
		}
		return s.write(r)
	})
}

// Create publishes a newly committed immutable identity. Repeating the exact
// commit is idempotent; an ID can never be rebound to another frozen source.
func (s *Store) Create(record Record) error {
	return s.gate(func() error {
		old, err := s.Read(record.ID)
		if err == nil {
			if old.Deleting {
				return ErrDeleted
			}
			if old.Owner != record.Owner || !sameOrigin(old.Origin, record.Origin) {
				return ErrConflict
			}
			return nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return s.write(record)
	})
}

// BindScope fixes the authenticated Live scope during the first activation,
// before semantic metadata can be published or OPEN can succeed. Reconnects
// must prove the same scope; other identity fields are never changed here.
func (s *Store) BindScope(id, owner, scope string) error {
	if scope == "" {
		return ErrConflict
	}
	return s.gate(func() error {
		r, err := s.Read(id)
		if err != nil {
			return err
		}
		if r.Deleted {
			return ErrDeleted
		}
		if r.Deleting {
			return ErrDeleting
		}
		if r.Owner != owner {
			return ErrStale
		}
		if r.Origin.Kind != "live" {
			return ErrConflict
		}
		if r.Origin.Scope != "" {
			if r.Origin.Scope != scope {
				return ErrConflict
			}
			return nil
		}
		if r.Metadata != nil || r.Complete {
			return ErrConflict
		}
		r.Origin.Scope = scope
		return s.write(r)
	})
}

// Claim holds every nonblocking writer lock before changing records. It never
// consumes an inherited Live stream while another writer owns any object.
type Claim struct {
	mu    sync.Mutex
	files map[string]*os.File
}

// Release ends one object's writer ownership after its actual I/O has drained.
// The rest of the fixed batch keeps its independent claims.
func (c *Claim) Release(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	f := c.files[id]
	if f == nil {
		return nil
	}
	delete(c.files, id)
	return f.Close()
}
func (c *Claim) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var err error
	for _, f := range c.files {
		err = errors.Join(err, f.Close())
	}
	c.files = nil
	return err
}

func (s *Store) Claim(records []Record, explicit bool) (_ *Claim, retErr error) {
	ordered := append([]Record(nil), records...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].ID < ordered[j].ID })
	c := &Claim{files: map[string]*os.File{}}
	defer func() {
		if retErr != nil {
			c.Close()
		}
	}()
	for i, r := range ordered {
		if err := r.validate(); err != nil {
			return nil, err
		}
		if i > 0 && ordered[i-1].ID == r.ID {
			return nil, ErrConflict
		}
		f, err := lockFile(filepath.Join(s.records, s.key(r.ID)+".writer"), unix.LOCK_EX|unix.LOCK_NB)
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, ErrInUse
		}
		if err != nil {
			return nil, err
		}
		c.files[r.ID] = f
	}
	retErr = s.gate(func() error {
		next := make([]Record, 0, len(ordered))
		for _, r := range ordered {
			old, err := s.Read(r.ID)
			if err == nil {
				if !activatedOrigin(r.Origin, old.Origin) {
					return ErrConflict
				}
				if old.Deleting && (!old.Deleted || !explicit || r.Origin.Kind != "live") {
					return ErrDeleted
				}
				if old.Complete && !old.Deleted {
					continue
				}
				if !old.Deleted {
					old.Owner = r.Owner
					old.Provider = nil
					r = old
				}
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			next = append(next, r)
		}
		for _, r := range next {
			if err := s.write(r); err != nil {
				return err
			}
		}
		return nil
	})
	return c, retErr
}

// Protect covers an opening reader before it examines its provider, and stays
// held across RPC-to-file switching until the resulting Source is closed.
func (s *Store) Protect(id string) (io.Closer, Record, error) {
	f, err := lockFile(filepath.Join(s.records, s.key(id)+".readers"), unix.LOCK_SH)
	if err != nil {
		return nil, Record{}, err
	}
	r, err := s.Read(id)
	if err == nil && r.Deleted {
		err = ErrDeleted
	}
	if err == nil && r.Deleting {
		err = ErrDeleting
	}
	if err != nil {
		f.Close()
		return nil, r, err
	}
	return f, r, nil
}

func (s *Store) PublishLocal(id, owner, ref string) error {
	return s.Commit(id, owner, Completion{Ref: ref})
}

// Completion is the exact result of a successful ordinary sink pass. The
// adapter's evidence is committed together with its provider, never mirrored
// to a second independently mutable completion record.
type Completion struct {
	Ref      string
	Evidence json.RawMessage
}

func (s *Store) Commit(id, owner string, done Completion) error {
	if done.Ref == "" {
		return ErrConflict
	}
	return s.Update(id, owner, func(r *Record) error {
		if r.Complete && (r.LocalRef != done.Ref || !bytes.Equal(r.Evidence, done.Evidence)) {
			return ErrConflict
		}
		r.LocalRef = done.Ref
		r.Evidence = done.Evidence
		r.Provider = &Provider{Ref: done.Ref}
		r.Complete = true
		r.Error = ""
		return nil
	})
}

// MarkDeleting is invoked while the existing source/retained-graph admission
// fence is held. referenced is the complete graph result, not a process count.
// The caller releases that outer fence before cancellation, RPC or file I/O.
func (s *Store) PinOpening() (io.Closer, error) {
	return lockFile(filepath.Join(s.records, "opening.lock"), unix.LOCK_SH)
}

func (s *Store) MarkDeleting(id string, referenced bool) error {
	opening, err := lockFile(filepath.Join(s.records, "opening.lock"), unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		return ErrInUse
	}
	if err != nil {
		return err
	}
	defer opening.Close()
	return s.gate(func() error {
		r, err := s.Read(id)
		if err != nil {
			return err
		}
		if r.Deleting {
			return nil
		}
		if referenced {
			return ErrInUse
		}
		guard, err := lockFile(filepath.Join(s.records, s.key(id)+".readers"), unix.LOCK_EX|unix.LOCK_NB)
		if errors.Is(err, unix.EWOULDBLOCK) {
			return ErrInUse
		}
		if err != nil {
			return err
		}
		defer guard.Close()
		r.Deleting = true
		return s.write(r)
	})
}

// FinishDelete runs only after the writer and its real I/O have joined. Raw
// DELETE handlers may execute this intent, but may not create it themselves.
func (s *Store) FinishDelete(id, owner string, cleanup func(Record) error) error {
	r, err := s.Read(id)
	if err != nil {
		return err
	}
	if r.Deleted {
		return nil
	}
	if !r.Deleting {
		return ErrConflict
	}
	if r.Owner != owner {
		return ErrStale
	}
	if err = cleanup(r); err != nil {
		return err
	}
	return s.gate(func() error {
		latest, err := s.Read(id)
		if err != nil {
			return err
		}
		if latest.Owner != owner || !latest.Deleting {
			return ErrStale
		}
		latest.Deleted = true
		latest.Provider = nil
		latest.LocalRef = ""
		latest.Complete = false
		latest.Evidence = nil
		latest.Owned = nil
		latest.Versions = nil
		latest.Workspace = ""
		latest.Error = ""
		return s.write(latest)
	})
}

func (s *Store) ReserveOutput(id, owner, path string) error {
	if !safeRelative(path) {
		return ErrConflict
	}
	return s.Update(id, owner, func(r *Record) error {
		for _, p := range r.Owned {
			if p == path {
				return nil
			}
		}
		r.Owned = append(r.Owned, path)
		return nil
	})
}

// Workspace records ownership before any sink creates a partial or final
// carrier. Keeping the normal sink in this directory adds no staging copy.
func (s *Store) Workspace(id, owner string) (string, error) {
	path := filepath.Join(".holder", s.key(id)+".data")
	if err := s.Update(id, owner, func(r *Record) error {
		if r.Workspace != "" && r.Workspace != path {
			return ErrConflict
		}
		r.Workspace = path
		return nil
	}); err != nil {
		return "", err
	}
	root, err := os.OpenRoot(s.Directory)
	if err != nil {
		return "", err
	}
	defer root.Close()
	if err = root.MkdirAll(path, 0700); err != nil {
		return "", err
	}
	info, err := root.Lstat(path)
	if err != nil {
		return "", err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", ErrConflict
	}
	return filepath.Join(s.Directory, path), nil
}

func (s *Store) CleanupOwned(r Record) error {
	if err := s.cleanupVersions(r); err != nil {
		return err
	}
	root, err := os.OpenRoot(s.Directory)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, path := range append(append([]string{}, r.Owned...), r.Workspace) {
		if path == "" {
			continue
		}
		if !safeRelative(path) {
			return ErrConflict
		}
		if err = root.RemoveAll(path); err != nil {
			return err
		}
	}
	return nil
}

// RecoverDeletion resumes an existing intent after proving no writer remains.
// It does not launch a source, contact an upstream or touch unowned files.
func (s *Store) RecoverDeletion(id string, cleanup func(Record) error) error {
	f, err := lockFile(filepath.Join(s.records, s.key(id)+".writer"), unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		return ErrInUse
	}
	if err != nil {
		return err
	}
	defer f.Close()
	r, err := s.Read(id)
	if err != nil {
		return err
	}
	if !r.Deleting {
		return ErrConflict
	}
	return s.FinishDelete(id, r.Owner, cleanup)
}

func (s *Store) Records() ([]Record, error) {
	entries, err := os.ReadDir(s.records)
	if err != nil {
		return nil, err
	}
	var out []Record
	for _, e := range entries {
		if filepath.Ext(e.Name()) != ".json" {
			continue
		}
		if !e.Type().IsRegular() {
			return nil, ErrConflict
		}
		b, err := os.ReadFile(filepath.Join(s.records, e.Name()))
		if err != nil {
			return nil, err
		}
		var h struct {
			ID string `json:"id"`
		}
		if err = json.Unmarshal(b, &h); err != nil {
			return nil, err
		}
		if filepath.Base(s.path(h.ID)) != e.Name() {
			return nil, ErrConflict
		}
		r, err := s.Read(h.ID)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

// RecoverCompletion serializes local completion repair with the live Holder's
// writer claim. The resolver must verify the exact immutable output; absence
// alone never permits publishing a completion or changing ownership.
func (s *Store) RecoverCompletion(id string, resolve func(Record) error) error {
	f, err := lockFile(filepath.Join(s.records, s.key(id)+".writer"), unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		return ErrInUse
	}
	if err != nil {
		return err
	}
	defer f.Close()
	r, err := s.Read(id)
	if err != nil {
		return err
	}
	if r.Deleted || r.Deleting {
		return ErrDeleted
	}
	if r.Complete {
		return nil
	}
	return resolve(r)
}

// PinLiveSource covers the upstream lifetime, including the gap between the
// last durable completion and closing the connection. Shared pins permit
// independent fixed batches under the same binding. Process exit releases it.
func (s *Store) PinLiveSource(binding string) (io.Closer, error) {
	if binding == "" {
		return nil, ErrProtocol
	}
	return lockFile(filepath.Join(s.records, s.key(binding)+".upstream"), unix.LOCK_SH)
}

func (s *Store) LiveSourceIdle(binding string) (bool, error) {
	if binding == "" {
		return false, ErrProtocol
	}
	f, err := lockFile(filepath.Join(s.records, s.key(binding)+".upstream"), unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, f.Close()
}
