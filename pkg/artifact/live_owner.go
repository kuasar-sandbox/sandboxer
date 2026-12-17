package artifact

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
	"unicode/utf8"
)

// LiveOptions supplies launcher inputs. Refs is the complete same-publication
// inventory when any input is an already-connected FD. Files remain borrowed.
type LiveOptions struct {
	Directory, Owner, Mode, Executable string
	EnableCheckpoint                   bool
	Inputs                             []live.Input
	Files                              map[int]*os.File
	Refs                               []string
	RequiredRefs                       []string // Already-known roots/disks that must be in the FD inventory.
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
	Legacy      bool          `json:"-"`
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

// LiveOwner is a resolver/launcher handle, not a receiving worker or a source
// owner. Closing it never terminates a ready holder or removes a retained task.
type LiveOwner struct {
	mu                                sync.Mutex
	launchMu                          sync.Mutex
	storage                           *ProcessStorage
	key                               [32]byte
	directory, mode, executable       string
	record                            liveOwnerRecord // routing snapshot only; never written back
	inputs                            map[string]live.Input
	processes                         []*holder.Process
	closed, closing, readOnly, sealed bool
	users                             int
}

func liveRandomID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}
func liveObjectKey(binding string, ref manifest.Ref) string {
	sum := sha256.Sum256([]byte(binding + "\x00" + ref.Path))
	return hex.EncodeToString(sum[:])
}
func (s *ProcessStorage) NewLiveOwner(ctx context.Context, opts LiveOptions) (_ *LiveOwner, retErr error) {
	if !opts.EnableCheckpoint || !filepath.IsAbs(opts.Directory) || opts.Owner == "" {
		return nil, errors.New("Live launch requires enable-checkpoint and an owned absolute directory")
	}
	if opts.Mode == "" {
		opts.Mode = "local"
	}
	if opts.Mode != "local" && opts.Mode != "bundle" {
		return nil, holder.ErrProtocol
	}
	if err := s.ValidateHolderStorage(); err != nil {
		return nil, err
	}
	// Validate the complete FD inventory before copying handles or consuming
	// authentication, OPEN or any other upstream bytes.
	if err := validateRequiredLiveRefs(opts.Inputs, opts.Refs, opts.RequiredRefs); err != nil {
		return nil, err
	}
	names := map[string]bool{}
	var fdFiles []*os.File
	for _, input := range opts.Inputs {
		if names[input.Source] {
			return nil, holder.ErrConflict
		}
		names[input.Source] = true
		if input.Endpoint.Network == "fd" {
			fdFiles = append(fdFiles, opts.Files[input.Endpoint.FD])
			count := 0
			for _, raw := range opts.Refs {
				ref, err := manifest.ParseRef(raw)
				if err != nil || ref.Scheme != manifest.RefSchemeLive {
					return nil, holder.ErrProtocol
				}
				if ref.Source == input.Source {
					count++
				}
			}
			if count == 0 {
				return nil, errors.New("Live fd input requires the complete publication liveRefs before launch; prestart sandbox-ctl holder")
			}
		}
	}
	if err := live.ValidateFDs(fdFiles); err != nil {
		return nil, err
	}
	for _, raw := range opts.Refs {
		ref, err := manifest.ParseRef(raw)
		if err != nil || ref.Scheme != manifest.RefSchemeLive || !names[ref.Source] {
			return nil, holder.ErrProtocol
		}
	}
	if s == nil || s.CustomerKeyFunc() == nil {
		return nil, errors.New("Live launch requires customer key")
	}
	key, err := s.CustomerKeyFunc()()
	if err != nil {
		return nil, err
	}
	defer clear(key[:])
	store, err := holder.NewStore(opts.Directory)
	if err != nil {
		return nil, err
	}
	if _, err = store.Sandbox(opts.Owner); err != nil {
		return nil, err
	}
	executable, err := HolderExecutable(opts.Executable)
	if err != nil {
		return nil, err
	}
	o := &LiveOwner{directory: filepath.Join(opts.Directory, ".holder"), mode: opts.Mode, key: key, inputs: map[string]live.Input{}, executable: executable}
	o.storage, err = NewProcessStorageWithLocalAccess(s.ManifestConfig(), func() ([32]byte, error) { return o.key, nil }, s.LocalCodec(), s.LocalRequired())
	if err != nil {
		return nil, err
	}
	defer func() {
		if retErr != nil {
			o.Close()
		}
	}()
	for _, input := range opts.Inputs {
		endpoint := input.Endpoint.String()
		if input.Endpoint.Network == "fd" {
			endpoint = "fd"
		}
		binding, err := store.Binding(input.Source, endpoint, liveKeyID(key), true)
		if err != nil {
			return nil, err
		}
		o.inputs[binding.ID] = input
	}
	if err = o.refresh(); err != nil {
		if !os.IsNotExist(err) || len(opts.Inputs) != 0 {
			return nil, err
		}
		o.record = liveOwnerRecord{Version: 2, KeyID: liveKeyID(key), Aliases: map[string]string{}, Bindings: map[string]*liveBinding{}, Entries: map[string]*liveEntryRecord{}}
	}
	// Preflight all descriptors and bindings above. Independent connected
	// sources must not spend their handshake budget waiting for another
	// source's OPEN. Each has one holder and one fixed inventory.
	var launches sync.WaitGroup
	failures := make([]error, len(opts.Inputs))
	for i, input := range opts.Inputs {
		var refs []string
		for _, raw := range opts.Refs {
			ref, _ := manifest.ParseRef(raw)
			if ref.Source == input.Source {
				refs = append(refs, raw)
			}
		}
		if len(refs) > 0 {
			launches.Go(func() { failures[i] = o.launch(ctx, input, refs, opts.Files) })
		}
	}
	launches.Wait()
	if err = errors.Join(failures...); err != nil {
		return nil, err
	}
	if len(opts.Inputs) > 1 {
		if err = o.refresh(); err != nil {
			return nil, err
		}
	}
	return o, nil
}
func (o *LiveOwner) refresh() error {
	record, err := readLiveOwnerRecord(filepath.Dir(o.directory))
	if err != nil {
		if os.IsNotExist(err) {
			o.mu.Lock()
			empty := o.record.Version == 2 && o.record.Generation == ""
			o.mu.Unlock()
			if empty {
				return nil
			}
		}
		return err
	}
	if record.KeyID != liveKeyID(o.key) {
		return holder.ErrConflict
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return os.ErrClosed
	}
	if o.record.Generation != "" && o.record.Generation != record.Generation {
		return holder.ErrStale
	}
	o.record = record
	return nil
}

// launch reuses each valid object before acquiring a new fixed batch. A
// competing writer may win after this snapshot; that loser consumed no source
// bytes and must re-read the whole requested inventory before another attempt.
func (o *LiveOwner) launch(ctx context.Context, input live.Input, refs []string, files map[int]*os.File) error {
	for {
		missing, err := o.missingRefs(ctx, input, refs)
		if err != nil {
			return err
		}
		if len(missing) == 0 {
			return o.refresh()
		}
		err = o.launchBatch(ctx, input, missing, files)
		if !errors.Is(err, holder.ErrInUse) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}
func (o *LiveOwner) missingRefs(ctx context.Context, input live.Input, refs []string) ([]string, error) {
	store, err := holder.NewStore(filepath.Dir(o.directory))
	if err != nil {
		return nil, err
	}
	endpoint := input.Endpoint.String()
	if input.Endpoint.Network == "fd" {
		endpoint = "fd"
	}
	binding, err := store.Binding(input.Source, endpoint, liveKeyID(o.key), false)
	if err != nil {
		return nil, err
	}
	var missing []string
	for _, raw := range refs {
		ref, err := manifest.ParseRef(raw)
		if err != nil {
			return nil, err
		}
		r, err := store.Read(liveObjectKey(binding.ID, ref))
		if os.IsNotExist(err) {
			missing = append(missing, raw)
			continue
		}
		if err != nil {
			return nil, err
		}
		if r.Deleted {
			return nil, holder.ErrDeleted
		}
		if r.Deleting {
			return nil, holder.ErrDeleting
		}
		if binding.Scope == "" && r.Origin.Scope != "" {
			binding, err = store.Binding(input.Source, endpoint, liveKeyID(o.key), false)
			if err != nil {
				return nil, err
			}
		}
		if r.Origin.Kind != "live" || r.Origin.Binding != binding.ID ||
			r.Origin.Ref != ref.Service().String() ||
			r.Origin.Scope != "" && r.Origin.Scope != binding.Scope {
			return nil, holder.ErrConflict
		}
		if r.Complete {
			local, err := o.storage.HolderLocal(store.Directory)(ctx, r)
			if err != nil {
				return nil, err
			}
			if err = local.Close(); err != nil {
				return nil, err
			}
			continue
		}
		if r.Provider != nil && r.Provider.Peer != nil {
			alive, err := r.Provider.Peer.Alive()
			if err != nil {
				return nil, err
			}
			if alive {
				continue
			}
		}
		missing = append(missing, raw)
	}
	return missing, nil
}
func (o *LiveOwner) launchBatch(ctx context.Context, input live.Input, refs []string, files map[int]*os.File) error {
	args := []string{"--checkpoint-dir", filepath.Dir(o.directory), "--json", "--automatic"}
	if o.mode == "bundle" {
		args = append(args, "--mode", o.mode)
	}
	var inherited []*os.File
	endpoint := input.Endpoint.String()
	if input.Endpoint.Network == "fd" {
		file := files[input.Endpoint.FD]
		if file == nil {
			return errors.New("Live fd capability missing")
		}
		inherited = []*os.File{file}
		endpoint = "fd:3"
	}
	if input.Source != "" {
		endpoint = input.Source + "=" + endpoint
	}
	args = append(args, "--live-from", endpoint)
	for _, raw := range refs {
		args = append(args, "--live-ref", raw)
	}
	// The child has a separate process-local socket registry. Reserve the
	// connected capability here as well, before any child can use the stream.
	reservations, err := live.AcquireFDs(inherited)
	if err != nil {
		return err
	}
	release := func() {
		for _, conn := range reservations {
			_ = conn.Close()
		}
	}
	process, err := o.storage.StartHolder(o.executable, args, inherited, os.Stderr)
	if err != nil {
		release()
		return err
	}
	if len(reservations) != 0 {
		// Ready errors and closing the SDK handle do not prove child death.
		// Release only after the reaper confirms the exact process has exited.
		go func() { <-process.Done(); release() }()
	}
	o.mu.Lock()
	o.processes = append(o.processes, process)
	o.mu.Unlock()
	ready, err := process.WaitReady(ctx)
	if err != nil {
		// A competing fixed batch consumes no source bytes. Re-read its committed
		// providers; do not copy the FD into a second attempt or replace an owner.
		if ctx.Err() == nil {
			if o.recoverLaunch(ctx, input.Source, refs, process.PID()) == nil {
				return nil
			}
			wait, cancel := context.WithTimeout(ctx, time.Second)
			exitErr := process.WaitExit(wait)
			cancel()
			if exit, ok := exitErr.(interface{ ExitCode() int }); ok && exit.ExitCode() == 3 {
				return holder.ErrInUse
			}
		}
		return err
	}
	if ready.Directory != filepath.Dir(o.directory) {
		return holder.ErrConflict
	}
	return o.refresh()
}
func (o *LiveOwner) ensure(ctx context.Context, ref manifest.Ref, name string) (string, error) {
	o.launchMu.Lock()
	defer o.launchMu.Unlock()
	if err := o.refresh(); err != nil {
		return "", err
	}
	o.mu.Lock()
	id := o.record.Aliases[name]
	input, hasInput := o.inputs[id]
	readOnly, closed := o.readOnly, o.closed
	o.mu.Unlock()
	if closed {
		return "", os.ErrClosed
	}
	if id == "" {
		return "", holder.ErrUnavailable
	}
	store, err := holder.NewStore(filepath.Dir(o.directory))
	if err != nil {
		return "", err
	}
	key := liveObjectKey(id, ref)
	r, err := store.Read(key)
	if err == nil {
		if r.Deleted {
			return "", holder.ErrDeleted
		}
		if r.Deleting {
			return "", holder.ErrDeleting
		}
		if r.Origin.Ref != ref.Service().String() {
			return "", holder.ErrConflict
		}
		if r.Complete {
			return key, nil
		}
		if r.Provider != nil && r.Provider.Peer != nil {
			alive, probeErr := r.Provider.Peer.Alive()
			if probeErr != nil {
				return "", probeErr
			}
			if alive {
				return key, nil
			}
		}
	} else if !os.IsNotExist(err) {
		return "", err
	}
	if readOnly || !hasInput || input.Endpoint.Network == "fd" {
		return "", holder.ErrUnavailable
	}
	ref.Source = input.Source
	if err = o.launch(ctx, input, []string{ref.String()}, nil); err != nil {
		return "", err
	}
	return key, nil
}
func (o *LiveOwner) Open(ctx context.Context, ref manifest.Ref, inherited string) (fetch.Stream, string, error) {

	if ref.Scheme != manifest.RefSchemeLive {
		return nil, "", holder.ErrProtocol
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
	o.users++
	entry := o.record.Entries[liveObjectKey(o.record.Aliases[name], ref)]
	legacy := o.record.Version == 1 || entry != nil && entry.Legacy
	o.mu.Unlock()
	success := false
	defer func() {
		if !success {
			o.releaseReader()
		}
	}()
	if legacy {
		stream, scope, err := o.openLegacy(ctx, ref, name)
		if err != nil {
			return nil, "", err
		}
		success = true
		m := stream.(*liveHolderSource).metadata
		return &liveHolderSource{Stream: &liveReader{Stream: stream, release: o.releaseReader}, metadata: m}, scope, nil
	}

	id, err := o.ensure(ctx, ref, name)
	if err != nil {
		return nil, "", err
	}
	store, err := holder.NewStore(filepath.Dir(o.directory))
	if err != nil {
		return nil, "", err
	}
	source, err := holder.Open(ctx, store, id, o.storage.HolderLocal(filepath.Dir(o.directory)))
	if err != nil {
		return nil, "", err
	}
	record, err := store.Read(id)
	if err != nil || record.Metadata == nil {
		source.Close()
		return nil, "", errors.Join(holder.ErrConflict, err)
	}
	m := *record.Metadata
	if err = o.refresh(); err != nil {
		source.Close()
		return nil, "", err
	}
	success = true
	return &liveHolderSource{Stream: &liveReader{Stream: source, release: o.releaseReader}, metadata: live.Metadata{Ref: ref.Service().String(), Role: m.Role, Entry: m.Entry, Size: m.Size, PayloadSize: m.PayloadSize}}, name, nil
}
func (o *LiveOwner) Declare(ref manifest.Ref, inherited string) error {
	name := inherited
	if ref.Source != "" {
		name = ref.Source
	}
	o.mu.Lock()
	entry := o.record.Entries[liveObjectKey(o.record.Aliases[name], ref)]
	legacy := o.record.Version == 1 || entry != nil && entry.Legacy
	o.mu.Unlock()
	if legacy {
		stream, _, err := o.openLegacy(context.Background(), ref, name)
		if err != nil {
			return err
		}
		return stream.Close()
	}
	_, err := o.ensure(context.Background(), ref, name)
	return err
}
func (o *LiveOwner) Seal(ctx context.Context, _ string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return o.refresh()
}
func (o *LiveOwner) Wait(ctx context.Context) error {
	o.mu.Lock()
	processes := append([]*holder.Process(nil), o.processes...)
	o.mu.Unlock()
	var err error
	for _, p := range processes {
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-p.Done():
			err = errors.Join(err, p.ExitError())
		}
	}
	return err
}
func (o *LiveOwner) Close() error {

	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return nil
	}
	o.closed = true
	empty := o.users == 0
	o.mu.Unlock()
	if empty {
		return o.storage.Close()
	}
	return nil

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

func (o *LiveOwner) releaseReader() {
	o.mu.Lock()
	o.users--
	finish := o.closed && o.users == 0
	o.mu.Unlock()
	if finish {
		o.storage.Close()
	}
}

type liveReader struct {
	fetch.Stream
	once    sync.Once
	release func()
}

func (r *liveReader) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	return carrier.RunAtContext(ctx, r.Stream, off, limit)
}

func (r *liveReader) Close() error {
	var err error
	r.once.Do(func() { err = r.Stream.Close(); r.release() })
	return err
}
func (o *LiveOwner) openLegacy(ctx context.Context, ref manifest.Ref, name string) (fetch.Stream, string, error) {
	record, err := readLegacyLiveOwnerRecord(filepath.Dir(o.directory))
	if err != nil {
		return nil, "", err
	}
	id := record.Aliases[name]
	if id == "" && len(name) > 1 && name[0] == 'b' && record.Bindings[name[1:]] != nil {
		id = name[1:]
	}
	entry := record.Entries[liveObjectKey(id, ref)]
	if id == "" || entry == nil || entry.Released {
		return nil, "", holder.ErrUnavailable
	}
	if entry.Received == nil {
		return nil, "", errors.New("legacy active Live holder requires node drain before upgrade")
	}
	if err = VerifyLiveReuse(*entry.Received, ref, o.key); err != nil {
		return nil, "", err
	}
	local, err := manifest.ParseRef(entry.Received.LocalRef)
	if err != nil {
		return nil, "", err
	}
	path, err := manifest.RefLocations(nil).ResolveFile(local, filepath.Join(filepath.Dir(o.directory), ".live"))
	if err != nil {
		return nil, "", err
	}
	pin, err := memorycheckpoint.PinExistingDirectory(filepath.Dir(o.directory))
	if err != nil {
		return nil, "", err
	}
	stream, err := o.storage.OpenFileWithLocations(ctx, path, local, nil)
	if err != nil {
		pin.Close()
		return nil, "", err
	}
	return &liveHolderSource{Stream: &liveReader{Stream: stream, release: func() { pin.Close() }}, metadata: entry.Metadata}, name, nil
}

func (o *LiveOwner) recoverLaunch(ctx context.Context, alias string, refs []string, pid int) error {
	if err := o.refresh(); err != nil {
		return err
	}
	o.mu.Lock()
	binding := o.record.Aliases[alias]
	o.mu.Unlock()
	if binding == "" {
		return holder.ErrUnavailable
	}
	store, err := holder.NewStore(filepath.Dir(o.directory))
	if err != nil {
		return err
	}
	for _, raw := range refs {
		ref, err := manifest.ParseRef(raw)
		if err != nil {
			return err
		}
		if _, err = holder.RecoverReady(ctx, store, []string{liveObjectKey(binding, ref)}, pid); err != nil {
			return err
		}
	}
	return nil
}
