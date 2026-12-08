package artifact

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/internal/writebudget"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"golang.org/x/sys/unix"
)

// LiveOptions describes one receiving owner. Directory is private checkpoint
// storage belonging to Owner, never an ordinary run directory or a shared cache.
// Files are borrowed; all socket copies are acquired before any protocol bytes.
type LiveOptions struct {
	Directory        string
	Owner            string
	Mode             string
	EnableCheckpoint bool
	Inputs           []live.Input
	Files            map[int]*os.File
	// ReceiveConcurrency defaults to two. Foreground registration/read never
	// enters this queue. DiskBytes bounds encoded bytes in concurrent uncommitted carriers;
	// zero uses the filesystem's available-space budget.
	ReceiveConcurrency int
	DiskBytes          uint64
}

type liveBinding struct {
	ID    string `json:"id"`
	Scope string `json:"scope,omitempty"`
}

type liveEntryRecord struct {
	Binding     string        `json:"binding"`
	Input       string        `json:"input"`
	Source      string        `json:"source"`
	Metadata    live.Metadata `json:"metadata"`
	Received    *LiveReceived `json:"received,omitempty"`
	Error       string        `json:"error,omitempty"`
	HolderRef   string        `json:"holder_ref,omitempty"`
	QueuedAt    int64         `json:"queued_at,omitempty"`
	StartedAt   int64         `json:"started_at,omitempty"`
	CompletedAt int64         `json:"completed_at,omitempty"`
	Bytes       uint64        `json:"bytes,omitempty"`
	Attempts    int           `json:"attempts,omitempty"`
	Released    bool          `json:"released,omitempty"`
}

type liveOwnerRecord struct {
	Version    int                                  `json:"version"`
	Owner      string                               `json:"owner"`
	Generation string                               `json:"generation"`
	KeyID      string                               `json:"key_id"`
	Aliases    map[string]string                    `json:"aliases"`
	Bindings   map[string]*liveBinding              `json:"bindings"`
	Entries    map[string]*liveEntryRecord          `json:"entries"`
	Holder     *memorycheckpoint.LiveHolderIdentity `json:"holder,omitempty"`
}

type liveEntry struct {
	ready    chan struct{}
	source   *live.SwitchingSource
	err      error
	done     chan struct{}
	local    bool          // owner.mu; set only after SwitchLocal
	started  bool          // owner.mu; metadata opening has one owner
	demand   chan struct{} // non-nil for declared cold layers; closed under owner.mu on demand
	demanded bool
	bytes    atomic.Uint64
}

// LiveOwner owns one graph's sessions and receiving tasks independently of VM
// readers. Opening metadata only borrows an existing task. A foreground open
// never waits for a download worker or an older reader to drain.
type LiveOwner struct {
	ctx             context.Context
	cancel          context.CancelFunc
	storage         *ProcessStorage
	key             [32]byte
	directory       string
	mode            string
	lock            *os.File
	sources         *live.SourceSet
	mu              sync.Mutex
	metadataMu      sync.Mutex // file I/O only; never held by foreground readers
	metadataVersion uint64     // mu
	metadataSaved   uint64     // metadataMu
	record          liveOwnerRecord
	entries         map[string]*liveEntry
	groups          map[string]*live.Group
	workers         chan struct{}
	metadataWorkers chan struct{}
	diskBudget      uint64
	diskReserved    uint64 // liveReceiving.mu
	jobs            sync.WaitGroup
	closed          bool
	closing         bool
	holderUsers     int
	holderIdle      chan struct{}
	once            sync.Once
	readOnly        bool
	sealed          bool
	sealDone        chan struct{}
	sealErr         error
	holder          *memorycheckpoint.LiveHolder
	server          *live.Server
	gcPin           *os.File
	jobCtx          context.Context
	jobCancel       context.CancelFunc
	upstreamOnce    sync.Once
}

func liveRandomID() string {
	var value [16]byte
	rand.Read(value[:])
	return hex.EncodeToString(value[:])
}

// NewLiveOwner creates one independent receiver. Closing parent storage cannot
// close its key, codecs or manifest clients. Its metadata uses ordinary write /
// close / rename semantics; none of these records is a durability barrier.
func (s *ProcessStorage) NewLiveOwner(ctx context.Context, opts LiveOptions) (_ *LiveOwner, retErr error) {
	if !opts.EnableCheckpoint || !filepath.IsAbs(opts.Directory) || opts.Owner == "" {
		return nil, errors.New("Live reception requires enable-checkpoint and an owned absolute checkpoint directory")
	}
	if opts.Mode == "" {
		opts.Mode = "local"
	}
	if opts.Mode != "local" && opts.Mode != "bundle" {
		return nil, errors.New("invalid Live checkpoint mode")
	}
	if opts.ReceiveConcurrency == 0 {
		opts.ReceiveConcurrency = 2
	}
	if opts.ReceiveConcurrency < 1 {
		return nil, errors.New("Live receive concurrency must be positive")
	}
	if s == nil || s.CustomerKeyFunc() == nil {
		return nil, errors.New("Live reception requires customer key")
	}
	key, err := s.CustomerKeyFunc()()
	if err != nil {
		return nil, err
	}
	defer clear(key[:])
	if err := os.MkdirAll(opts.Directory, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(opts.Directory)
	if err != nil {
		return nil, err
	}
	directory, err := os.Open(opts.Directory)
	if err != nil {
		return nil, err
	}
	var st unix.Stat_t
	err = unix.Fstat(int(directory.Fd()), &st)
	directory.Close()
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || st.Uid != uint32(os.Geteuid()) || st.Mode&0022 != 0 {
		return nil, errors.New("Live reception directory must be owned by this user and not writable by others")
	}
	private := filepath.Join(opts.Directory, ".live")
	if err := os.MkdirAll(private, 0700); err != nil {
		return nil, err
	}
	privateInfo, err := os.Lstat(private)
	if err != nil {
		return nil, err
	}
	if err := unix.Lstat(private, &st); err != nil {
		return nil, err
	}
	if !privateInfo.IsDir() || privateInfo.Mode()&0077 != 0 || st.Uid != uint32(os.Geteuid()) {
		return nil, errors.New("Live private directory must be a private real directory")
	}
	fd, err := unix.Open(filepath.Join(private, "owner.lock"), unix.O_RDWR|unix.O_CREAT|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	lock := os.NewFile(uintptr(fd), "live-owner")
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("Live receiving owner already active: %w", err)
	}
	life, cancel := context.WithCancel(ctx)
	o := &LiveOwner{ctx: life, cancel: cancel, directory: private, mode: opts.Mode, lock: lock, key: key, entries: map[string]*liveEntry{}, groups: map[string]*live.Group{}, workers: make(chan struct{}, opts.ReceiveConcurrency), metadataWorkers: make(chan struct{}, 4), diskBudget: opts.DiskBytes}
	o.jobCtx, o.jobCancel = context.WithCancel(life)
	defer func() {
		if retErr != nil {
			o.Close()
		}
	}()
	o.storage, err = NewProcessStorageWithLocalAccess(s.ManifestConfig(), func() ([32]byte, error) { return o.key, nil }, s.LocalCodec(), s.LocalRequired())
	if err != nil {
		return nil, err
	}
	o.gcPin, err = memorycheckpoint.PinDirectory(opts.Directory)
	if err != nil {
		return nil, err
	}
	o.record = liveOwnerRecord{Version: 1, Owner: opts.Owner, Generation: liveRandomID(), KeyID: liveKeyID(key), Aliases: map[string]string{}, Bindings: map[string]*liveBinding{}, Entries: map[string]*liveEntryRecord{}}
	saved, err := readLiveOwnerRecord(opts.Directory)
	if err == nil {
		o.record = saved
		if o.record.Version != 1 || o.record.Owner != opts.Owner || o.record.KeyID != liveKeyID(key) || o.record.Aliases == nil || o.record.Bindings == nil || o.record.Entries == nil {
			return nil, errors.New("Live checkpoint owner or key identity mismatch")
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	for _, input := range opts.Inputs {
		name := input.Source
		if name == "" {
			continue
		}
		collision := s.liveBorrowed[name] != nil
		if s.liveOwner != nil {
			if id, known := s.liveOwner.BindingID(name); known && name == "b"+id {
				collision = true
			}
		}
		if s.liveImports != nil {
			s.liveImports.mu.Lock()
			_, known := s.liveImports.index[name]
			s.liveImports.mu.Unlock()
			collision = collision || known
		}
		if collision {
			return nil, fmt.Errorf("Live source %q conflicts with a retained private binding", name)
		}
	}
	o.sources, err = live.NewSourceSet(life, key, opts.Inputs, opts.Files)
	if err != nil {
		return nil, err
	}
	newGroups := map[*live.Group]string{}
	for _, input := range opts.Inputs {
		group, err := o.sources.Group(input.Source)
		if err != nil {
			return nil, err
		}
		id := o.record.Aliases[input.Source]
		if id == "" {
			id = newGroups[group]
			if id == "" {
				id = liveRandomID()
				newGroups[group] = id
				o.record.Bindings[id] = &liveBinding{ID: id}
			}
			o.record.Aliases[input.Source] = id
		}
		binding := o.record.Bindings[id]
		if binding == nil || binding.ID != id {
			return nil, errors.New("Live alias has no binding")
		}
		if binding.Scope != "" {
			value, err := hex.DecodeString(binding.Scope)
			if err != nil || len(value) != 32 {
				return nil, errors.New("invalid Live saved scope")
			}
			var scope [32]byte
			copy(scope[:], value)
			if err := group.ExpectScope(scope); err != nil {
				return nil, err
			}
		}
		o.groups[id] = group
		privateName := "b" + id
		if existing := o.record.Aliases[privateName]; existing != "" && existing != id {
			return nil, errors.New("Live private binding alias conflicts with configured source")
		}
		o.record.Aliases[privateName] = id
	}
	return o, nil
}

func liveObjectKey(binding string, ref manifest.Ref) string {
	sum := sha256.Sum256([]byte(binding + "\x00" + ref.Path))
	return hex.EncodeToString(sum[:])
}

// Open resolves identity first. It never searches another alias, enumerates
// files, or starts a new download to repair insufficient completion evidence.
func (o *LiveOwner) Open(ctx context.Context, ref manifest.Ref, inherited string) (fetch.Stream, string, error) {
	if ref.Scheme != manifest.RefSchemeLive {
		return nil, "", errors.New("Live owner requires live ref")
	}
	name := inherited
	if ref.Source != "" {
		name = ref.Source
	}
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return nil, "", os.ErrClosed
	}
	id := o.record.Aliases[name]
	if id == "" {
		o.mu.Unlock()
		return nil, "", fmt.Errorf("Live source %q: no exact binding", name)
	}
	key := liveObjectKey(id, ref)
	entry := o.entries[key]
	if o.readOnly && entry == nil {
		o.mu.Unlock()
		latest, err := readLiveOwnerRecord(filepath.Dir(o.directory))
		o.mu.Lock()
		if err != nil {
			o.mu.Unlock()
			return nil, "", err
		}
		if o.closed || o.closing {
			o.mu.Unlock()
			return nil, "", os.ErrClosed
		}
		entry = o.entries[key]
		if latest.Generation != o.record.Generation || latest.Owner != o.record.Owner || latest.KeyID != o.record.KeyID || latest.Aliases[name] != id || latest.Bindings[id] == nil || (o.record.Bindings[id].Scope != "" && *latest.Bindings[id] != *o.record.Bindings[id]) {
			o.mu.Unlock()
			return nil, "", errors.New("Live checkpoint identity changed before open")
		}
		prior, next := o.record.Entries[key], latest.Entries[key]
		o.record.Bindings[id] = latest.Bindings[id]
		if prior != nil && next != nil && next.Input == prior.Input && (prior.Metadata == (live.Metadata{}) || next.Metadata == prior.Metadata) {
			o.record.Entries[key] = next
		}
	}
	if saved := o.record.Entries[key]; saved != nil {
		if saved.Released {
			o.mu.Unlock()
			return nil, "", errors.New("Live object dependency was released")
		}
		if saved.Binding != id {
			o.mu.Unlock()
			return nil, "", errors.New("Live object binding mismatch")
		}
		if saved.Received != nil {
			if err := VerifyLiveReuse(*saved.Received, ref, o.key); err != nil {
				o.mu.Unlock()
				return nil, "", err
			}
		} else if saved.Input != ref.Service().String() {
			o.mu.Unlock()
			return nil, "", fmt.Errorf("Live object %s: pending binding has incompatible integrity constraint", ref.Service().String())
		}
	}
	if entry == nil {
		if o.closing {
			o.mu.Unlock()
			return nil, "", os.ErrClosed
		}
		if (o.sealed || o.sealDone != nil) && o.record.Entries[key] == nil {
			o.mu.Unlock()
			return nil, "", errors.New("Live object is outside the sealed receiving closure")
		}
		entry = &liveEntry{ready: make(chan struct{}), done: make(chan struct{})}
		o.entries[key] = entry
	}
	if entry.demand != nil && !entry.demanded {
		entry.demanded = true
		close(entry.demand)
	}
	if !entry.started {
		entry.started = true
		o.jobs.Add(1)
		go o.openEntry(key, id, name, ref.Service(), entry)
	}
	o.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, "", ctx.Err()
	case <-entry.ready:
	}
	if entry.err != nil {
		return nil, "", entry.err
	}
	stream, err := entry.source.Borrow()
	return stream, name, err
}

func (o *LiveOwner) openEntry(key, id, name string, ref manifest.Ref, entry *liveEntry) {
	defer o.jobs.Done()
	defer close(entry.done)
	var stream fetch.Stream
	var metadata live.Metadata
	o.mu.Lock()
	saved := o.record.Entries[key]
	group := o.groups[id]
	o.mu.Unlock()
	if saved != nil && saved.Received != nil {
		localRef, err := manifest.ParseRef(saved.Received.LocalRef)
		if err == nil {
			path := localRef.Path
			if !filepath.IsAbs(path) {
				path = filepath.Join(o.directory, path)
			}
			var opened *OpenedFile
			opened, err = o.storage.OpenFile(o.ctx, path, localRef)
			if err == nil {
				stream = opened
				err = validateLiveLocalMetadata(o.ctx, saved.Metadata, stream)
			}
		}
		if err != nil {
			if stream != nil {
				stream.Close()
			}
			entry.err = fmt.Errorf("Live object %s: completed binding cannot be opened: %w", ref.String(), err)
			close(entry.ready)
			return
		}
		metadata = saved.Metadata
	} else {
		if group == nil {
			entry.err = fmt.Errorf("Live source %q: incomplete object requires its matching live-from or holder", name)
			close(entry.ready)
			return
		}
		wireRef := ref.String()
		if o.readOnly {
			if saved == nil || saved.HolderRef == "" {
				entry.err = errors.New("Live pending binding has no verified holder object")
				close(entry.ready)
				return
			}
			wireRef = saved.HolderRef
		}
		remote, err := openLiveEntry(o.jobCtx, group, wireRef, entry.demand)
		if err != nil {
			entry.err = err
			close(entry.ready)
			return
		}
		stream, metadata = remote, remote.Metadata()
		if o.readOnly {
			latest, refreshErr := readLiveOwnerRecord(filepath.Dir(o.directory))
			if refreshErr == nil {
				o.mu.Lock()
				prior := o.record.Bindings[id]
				next := latest.Bindings[id]
				if latest.Generation != o.record.Generation || latest.KeyID != o.record.KeyID || latest.Owner != o.record.Owner || next == nil || (prior.Scope != "" && prior.Scope != next.Scope) {
					refreshErr = errors.New("Live holder binding changed while opening a cold layer")
				} else {
					o.record.Bindings[id] = next
				}
				o.mu.Unlock()
			}
			if refreshErr != nil {
				stream.Close()
				entry.err = refreshErr
				close(entry.ready)
				return
			}
			metadata.Ref = ref.String()
			if saved.Metadata.Ref != "" && saved.Metadata != metadata {
				stream.Close()
				entry.err = errors.New("Live holder object metadata mismatch")
				close(entry.ready)
				return
			}
			stream = &liveHolderSource{Stream: stream, metadata: metadata}
		}
		scope, ok := group.Scope()
		if !ok {
			stream.Close()
			entry.err = errors.New("Live source has no authenticated scope")
			close(entry.ready)
			return
		}
		o.mu.Lock()
		binding := o.record.Bindings[id]
		scopeText := hex.EncodeToString(scope[:])
		if !o.readOnly && binding.Scope != "" && binding.Scope != scopeText {
			err = live.ErrScopeChanged
		} else if !o.readOnly {
			binding.Scope = scopeText
		}
		if saved != nil && saved.Metadata.Ref != "" && saved.Metadata != metadata {
			err = errors.New("Live saved object metadata changed")
		}
		if err == nil && !o.readOnly {
			if saved == nil {
				saved = &liveEntryRecord{Binding: id, Input: ref.String(), Source: name, QueuedAt: time.Now().UnixNano()}
			}
			saved.Metadata = metadata
			o.record.Entries[key] = saved
			err = o.saveLocked()
		}
		o.mu.Unlock()
		if err != nil {
			stream.Close()
			entry.err = err
			close(entry.ready)
			return
		}
	}
	stable, err := live.NewSwitchingSource(metadata, stream)
	if err != nil {
		stream.Close()
		entry.err = err
		close(entry.ready)
		return
	}
	entry.source = stable
	close(entry.ready)
	if saved.Received != nil || o.readOnly {
		if saved.Received != nil {
			o.mu.Lock()
			entry.local = true
			o.mu.Unlock()
		}
		return
	}
	o.receiveEntry(key, entry, saved)
}

func (o *LiveOwner) receiveEntry(key string, entry *liveEntry, saved *liveEntryRecord) {
	metadata, stable := saved.Metadata, entry.source
	select {
	case o.workers <- struct{}{}:
	case <-o.jobCtx.Done():
		return
	}
	defer func() { <-o.workers }()
	select {
	case liveReceiving.workers <- struct{}{}:
	case <-o.jobCtx.Done():
		return
	}
	defer func() { <-liveReceiving.workers }()
	// The ordinary sink owns its one staging carrier. A failed receiving task
	// leaves the verified network reader available to foreground users.
	var received LiveReceived
	var local fetch.Stream
	var err error
	for attempt, delay := range []time.Duration{0, 100 * time.Millisecond, 500 * time.Millisecond} {
		if delay != 0 {
			timer := time.NewTimer(delay)
			select {
			case <-o.jobCtx.Done():
				timer.Stop()
				err = o.jobCtx.Err()
			case <-timer.C:
			}
			if o.jobCtx.Err() != nil {
				break
			}
		}
		o.mu.Lock()
		saved.Attempts++
		if saved.StartedAt == 0 {
			saved.StartedAt = time.Now().UnixNano()
		}
		o.mu.Unlock()
		var budget *liveDiskReservation
		budget, err = o.beginReceiveDisk()
		if err == nil {
			ctx := writebudget.WithReservation(o.jobCtx, func(n int) (func(int), error) { return budget.reserve(o.jobCtx, n) })
			received, local, err = o.storage.ReceiveLive(ctx, o.directory, key, o.mode, metadata, &liveCountingSource{Source: stable, bytes: &entry.bytes})
			budget.release()
		}
		if err == nil || received.LocalRef != "" || !errors.Is(err, unix.ENOSPC) || attempt == 2 {
			break
		}
	}
	if err == nil {
		o.mu.Lock()
		saved.Received = &received
		saved.CompletedAt, saved.Bytes, saved.Error = time.Now().UnixNano(), entry.bytes.Load(), ""
		err = o.saveLocked()
		if err != nil {
			saved.Received = nil
		}
		o.mu.Unlock()
		if err == nil {
			err = stable.SwitchLocal(local)
		}
		if err != nil {
			local.Close()
		}
		if err == nil {
			o.mu.Lock()
			entry.local = true
			saved.Error = ""
			o.mu.Unlock()
			o.maybeCloseUpstream()
		}
	}
	if err != nil {
		o.mu.Lock()
		saved.Error = err.Error()
		saved.Bytes = entry.bytes.Load()
		_ = o.saveLocked()
		o.mu.Unlock()
	}
}

// saveLocked snapshots under mu, then releases it for ordinary file I/O. A newer
// snapshot includes earlier mutations; versioning prevents an older waiter from
// overwriting it. The caller owns mu again on return. No Sync is introduced.
func (o *LiveOwner) saveLocked() (retErr error) {
	data, err := json.Marshal(&o.record)
	if err != nil {
		return err
	}
	o.metadataVersion++
	version := o.metadataVersion
	o.mu.Unlock()
	defer o.mu.Lock()
	o.metadataMu.Lock()
	defer o.metadataMu.Unlock()
	if version <= o.metadataSaved {
		return nil
	}
	file, err := os.CreateTemp(o.directory, ".binding-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := file.Write(data)
	if err = errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), filepath.Join(o.directory, "bindings.json")); err != nil {
		return err
	}
	o.metadataSaved = version
	return nil
}

// Wait receives the graph already enumerated by the owner. Callers must finish
// dependency enumeration before waiting. Errors remain specific to their layer.
func (o *LiveOwner) Wait(ctx context.Context) error {
	o.mu.Lock()
	type waitingEntry struct {
		entry *liveEntry
		done  <-chan struct{}
	}
	entries := make([]waitingEntry, 0, len(o.entries))
	for _, e := range o.entries {
		entries = append(entries, waitingEntry{e, e.done})
	}
	o.mu.Unlock()
	for _, e := range entries {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-e.done:
		}
		if e.entry.err != nil {
			return e.entry.err
		}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	var err error
	for _, e := range o.record.Entries {
		if e.Error != "" {
			err = errors.Join(err, fmt.Errorf("Live object %s: %s", e.Input, e.Error))
		}
	}
	return err
}

func (o *LiveOwner) Close() error {
	if o == nil {
		return nil
	}
	var err error
	o.once.Do(func() {
		o.mu.Lock()
		o.closing = true
		idle := o.holderIdle
		sealed := o.sealDone
		o.mu.Unlock()
		if sealed != nil {
			<-sealed
		}
		if idle != nil {
			<-idle
		}
		o.mu.Lock()
		o.closed = true
		o.mu.Unlock()
		if o.jobCancel != nil {
			o.jobCancel()
		}
		o.jobs.Wait()
		for _, e := range o.entries {
			if e.source != nil {
				e.source.Close()
				e.source.WaitClosed()
			}
		}
		if o.holder != nil {
			err = errors.Join(err, o.holder.Close())
		}
		o.closeUpstream()
		o.cancel()
		if o.storage != nil {
			err = errors.Join(err, o.storage.Close())
		}
		if o.lock != nil {
			err = errors.Join(err, o.lock.Close())
		}
		if o.gcPin != nil {
			err = errors.Join(err, o.gcPin.Close())
		}
		clear(o.key[:])
	})
	return err
}

func (o *LiveOwner) closeUpstream() {
	o.upstreamOnce.Do(func() {
		if o.sources != nil {
			o.sources.Close()
		} else {
			seen := map[*live.Group]bool{}
			for _, g := range o.groups {
				if !seen[g] {
					seen[g] = true
					g.Close()
				}
			}
		}
	})
}

func (o *LiveOwner) maybeCloseUpstream() {
	o.mu.Lock()
	if !o.sealed || o.readOnly || o.closed {
		o.mu.Unlock()
		return
	}
	var sources []*live.SwitchingSource
	for _, e := range o.entries {
		if !e.local {
			o.mu.Unlock()
			return
		}
		sources = append(sources, e.source)
	}
	o.mu.Unlock()
	go func() {
		for _, source := range sources {
			source.WaitRemoteDrained()
		}
		o.closeUpstream()
	}()
}

func strictLiveJSON(raw []byte, value any) error {
	if !utf8.Valid(raw) {
		return errors.New("Live binding JSON is not UTF-8")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	var unique func() error
	unique = func() error {
		t, err := d.Token()
		if err != nil {
			return err
		}
		switch t {
		case json.Delim('{'):
			seen := map[string]bool{}
			for d.More() {
				t, err := d.Token()
				if err != nil {
					return err
				}
				k, ok := t.(string)
				if !ok || seen[k] {
					return errors.New("duplicate Live binding JSON key")
				}
				seen[k] = true
				if err := unique(); err != nil {
					return err
				}
			}
			_, err = d.Token()
			return err
		case json.Delim('['):
			for d.More() {
				if err := unique(); err != nil {
					return err
				}
			}
			_, err = d.Token()
			return err
		}
		return nil
	}
	if err := unique(); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return errors.New("trailing Live binding JSON")
	}
	d = json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	return d.Decode(value)
}

var _ io.Closer = (*LiveOwner)(nil)
