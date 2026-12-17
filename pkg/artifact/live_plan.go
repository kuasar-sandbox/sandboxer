package artifact

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

// LivePlan is one frozen selection. Report and the service inventory are built
// together, once. Closing a plan prevents new registrations and releases pins
// only after its existing registrations have drained. It never writes payload.
type LivePlan struct {
	Result     PublishResult
	Report     LivePublishReport
	Disk       *DiskV1
	DiskReport LiveDiskReport
	owner      *livePublishTarget
}

func (p *LivePlan) Close() error {
	if p == nil || p.owner == nil {
		return nil
	}
	return p.owner.Close()
}

func (p *LivePlan) References() []string { return p.owner.inventory() }

// Server borrows this plan; the caller owns the transport and must cancel it
// before closing the plan. Authentication uses the task's fixed customer key.
func (p *LivePlan) Server(key [32]byte, maxStreams uint32) (*live.Server, error) {
	if p == nil || p.owner == nil {
		return nil, errors.New("Live plan is missing")
	}
	objects := make(map[string]live.OpenArtifact, len(p.owner.objects))
	for ref, object := range p.owner.objects {
		objects[ref] = func(ctx context.Context) (*live.Artifact, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			release, err := p.owner.borrow()
			if err != nil {
				return nil, err
			}
			return &live.Artifact{Metadata: object.metadata, Source: object.source, Close: release}, nil
		}
	}
	return live.NewServer(key, objects, maxStreams)
}

// PlanLive uses the same frozen graph traversal as ordinary publication. The
// returned plan owns independent readers; Publisher.Close does not close it.
func (p *Publisher) PlanLive(ctx context.Context, source FrozenPublishSource, options RewriteOptions) (*LivePlan, error) {
	return p.planLive(ctx, source, options, "", "")
}

// PlanCheckpointLive binds every projection to one managed logical version.
// DiskName is evaluated against its frozen E, never against a running guest.
func (p *Publisher) PlanCheckpointLive(ctx context.Context, source FrozenPublishSource, sandboxID, checkpointID string) (*LivePlan, error) {
	if sandboxID == "" || checkpointID == "" || source.Reference == "" || source.Disk != nil {
		return nil, errors.New("managed Live publication requires a retained checkpoint")
	}
	return p.planLive(ctx, source, RewriteOptions{}, sandboxID, checkpointID)
}

func (p *Publisher) planLive(ctx context.Context, source FrozenPublishSource, options RewriteOptions, sandboxID, checkpointID string) (_ *LivePlan, retErr error) {
	if p == nil || p.storage == nil {
		return nil, errors.New("Live publication requires storage")
	}
	if _, ok := p.target.(*livePublishTarget); !ok {
		return nil, errors.New("Live plan requires the Live target")
	}
	ctx = context.WithValue(ctx, liveMetadataProofKey{}, true)
	target := newLivePublishTarget()
	target.sandboxID, target.checkpointID = sandboxID, checkpointID
	op := *p
	op.target, op.live = target, target
	// A reference memo from a previous plan is not an independent reader pin.
	op.diskMemo, op.memoryMemo, op.memoMu = nil, nil, nil
	plan := &LivePlan{owner: target}
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, plan.Close())
		}
	}()
	if source.Disk != nil || source.DiskName != "" || filepath.Ext(source.Reference) == ".disk-checkpoint" {
		if !options.empty() {
			return nil, errors.New("selected disk publication does not accept E/S rewrite options")
		}
		if err := op.planLiveDisk(ctx, source, plan); err != nil {
			return nil, err
		}
		return plan, nil
	}
	result, err := op.PublishFrozen(ctx, source, options)
	if err != nil {
		return nil, err
	}
	if sandboxID != "" && target.sandbox != nil {
		if err := op.projectRetainedDisks(ctx, source); err != nil {
			return nil, err
		}
	}
	if sandboxID != "" && result.Role == RoleSnapshot {
		if target.sandbox == nil {
			return nil, errors.New("missing frozen sandbox")
		}
		runtime, err := manifest.ParseBaseRef(target.sandbox.Boot.Runtime)
		if err != nil || runtime.Scheme != manifest.RefSchemeFile || runtime.DigestScheme != "digest" {
			return nil, errors.New("invalid captured runtime")
		}
		captured := manifest.RuntimeIdentity{Basename: runtime.Path, Digest: runtime.Digest}
		if err = captured.Validate(); err != nil {
			return nil, err
		}
		if r, e := manifest.ParseRef(result.Ref); e != nil || !r.Runtime.IsZero() && r.Runtime != captured {
			return nil, errors.New("snapshot runtime contradicts frozen sandbox")
		}
		result, err = result.withSnapshotRuntime(captured, source.Reference)
		if err != nil {
			return nil, err
		}
	}
	report, err := result.Report()
	if err != nil {
		return nil, err
	}
	plan.Result = result
	plan.Report, err = NewLivePublishReport(report, target.inventory(), result.Role)
	if err != nil {
		return nil, err
	}
	return plan, nil
}

type liveIdentity struct {
	SandboxID, CheckpointID, Anchor string
}

// liveObjectID uses the immutable recipe and metadata tail only. Neither
// local paths, endpoint aliases, nor the current backing store are inputs.
func liveObjectID(identity liveIdentity, role, entry string, size, payloadSize uint64, tail [32]byte) [32]byte {
	h := sha256.New()
	var b [8]byte
	for _, v := range []string{"kuasar/live/object", identity.SandboxID, identity.CheckpointID, role, identity.Anchor, entry} {
		binary.BigEndian.PutUint32(b[:4], uint32(len(v)))
		h.Write(b[:4])
		h.Write([]byte(v))
	}
	binary.BigEndian.PutUint64(b[:], size)
	h.Write(b[:])
	binary.BigEndian.PutUint64(b[:], payloadSize)
	h.Write(b[:])
	h.Write(tail[:])
	var key [32]byte
	h.Sum(key[:0])
	return key
}

type liveObject struct {
	metadata live.Metadata
	source   sparse.Source
}

type livePublishTarget struct {
	// A managed export binds every object, including inherited layers, to
	// the same frozen checkpoint. Standalone plans retain their own anchors.
	sandboxID, checkpointID string
	sandbox                 *config.PortableSandboxConfig
	retainedDisks           map[string]LiveCheckpointDisk
	objects                 map[string]liveObject
	closes                  []func() error
	pins                    map[string]*liveFilePin
	mu                      sync.Mutex
	readers                 int
	closing                 bool
	done                    chan struct{}
	err                     error
}

func newLivePublishTarget() *livePublishTarget {
	return &livePublishTarget{objects: make(map[string]liveObject), pins: make(map[string]*liveFilePin), done: make(chan struct{})}
}

func (t *livePublishTarget) inventory() []string {
	refs := make([]string, 0, len(t.objects))
	for ref := range t.objects {
		refs = append(refs, ref)
	}
	sort.Strings(refs)
	return refs
}

func (t *livePublishTarget) retain(close func() error) { t.closes = append(t.closes, close) }

func (t *livePublishTarget) borrow() (func() error, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closing {
		return nil, os.ErrClosed
	}
	t.readers++
	var once sync.Once
	return func() error {
		once.Do(func() {
			t.mu.Lock()
			t.readers--
			finish := t.closing && t.readers == 0
			t.mu.Unlock()
			if finish {
				t.finish()
			}
		})
		return nil
	}, nil
}

func (t *livePublishTarget) finish() {
	for i := len(t.closes) - 1; i >= 0; i-- {
		t.err = errors.Join(t.err, t.closes[i]())
	}
	close(t.done)
}

func (t *livePublishTarget) Close() error {
	t.mu.Lock()
	finish := !t.closing && t.readers == 0
	t.closing = true
	t.mu.Unlock()
	if finish {
		t.finish()
	}
	<-t.done
	return t.err
}

func (t *livePublishTarget) Put(context.Context, LogicalRole, sparse.Source) (string, error) {
	return "", errors.New("Live publication requires a frozen source identity")
}

func (t *livePublishTarget) put(ctx context.Context, role LogicalRole, source sparse.Source, identity liveIdentity) (string, error) {
	if identity.Anchor == "" {
		return "", fmt.Errorf("%s: 缺少稳定冻结身份，不能 Live 发布", role)
	}
	entry, err := locationPayloadName(role)
	if err != nil {
		return "", err
	}
	serviceRole := string(role)
	if role == RoleSandbox {
		serviceRole = "E"
	}
	if role == RoleSnapshot {
		serviceRole = "S"
	}
	payloadSize := source.Size()
	if provider, ok := source.(tarstream.IdentityProvider); ok {
		payloadSize, _, _ = provider.PayloadCommitment()
	}
	if payloadSize > source.Size() || source.Size()-payloadSize > 64<<20 {
		return "", errors.New("Live source has invalid metadata tail size")
	}
	// This is the real metadata tail, not a payload pre-read. It binds the
	// resulting E/S references and output view to the original frozen version.
	tail := make([]byte, int(source.Size()-payloadSize))
	if len(tail) != 0 {
		n, err := source.ReadAt(ctx, tail, payloadSize)
		if n != len(tail) || err != nil {
			return "", errors.Join(io.ErrUnexpectedEOF, err)
		}
	}
	if t.sandboxID != "" {
		identity.SandboxID, identity.CheckpointID = t.sandboxID, t.checkpointID
	}
	ref := manifest.NewLiveObjectRef(liveObjectID(identity, serviceRole, entry, source.Size(), payloadSize, sha256.Sum256(tail)))
	if provider, ok := source.(tarstream.IdentityProvider); ok {
		if digest, known := provider.TarStreamDigest(entry); known {
			ref.DigestScheme, ref.Digest = "digest", hex.EncodeToString(digest[:])
		}
	}
	raw := ref.String()
	if _, ok := t.objects[raw]; !ok {
		view := &liveFrozenSource{Source: source, identity: identity}
		t.objects[raw] = liveObject{metadata: live.Metadata{Ref: raw, Role: serviceRole, Entry: entry, Size: source.Size(), PayloadSize: payloadSize}, source: view}
	}
	return raw, nil
}

// liveFrozenSource is an operation-owned random-access view. Close only returns
// a graph traversal's borrow; the plan owns the underlying source and pin.
type liveFrozenSource struct {
	sparse.Source
	identity liveIdentity
	lease    *liveFilePin
	initGate sync.Once
	gate     chan struct{}
}

// A multiplexed Live reader already protects its backend and active borrows.
// Holding a second gate across a network round trip would block unrelated
// Guest demand behind a cold capture. Unknown producers still get one gate.
func concurrentLiveReader(src sparse.Source) bool {
	switch s := carrier.Underlying(src).(type) {
	case *live.Source, *live.RemoteSource, *live.SwitchingSource, *holder.Source, *liveFrozenSource:
		return true
	case *liveReader:
		return concurrentLiveReader(s.Stream)
	case *liveHolderSource:
		return concurrentLiveReader(s.Stream)
	case rewriteSourceStream:
		return concurrentLiveReader(s.Source)
	case *carrier.Layers:
		return s.All(concurrentLiveReader)
	default:
		return false
	}
}

func (s *liveFrozenSource) enter(ctx context.Context) error {
	s.initGate.Do(func() {
		if s.lease != nil || !concurrentLiveReader(s.Source) {
			s.gate = make(chan struct{}, 1)
		}
	})
	if s.gate == nil {
		return ctx.Err()
	}
	select {
	case s.gate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			s.leave()
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (s *liveFrozenSource) leave() {
	if s.gate != nil {
		<-s.gate
	}
}

func (*liveFrozenSource) Close() error                 { return nil }
func (s *liveFrozenSource) LiveIdentity() liveIdentity { return s.identity }
func (s *liveFrozenSource) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if err := s.enter(ctx); err != nil {
		return 0, err
	}
	defer s.leave()
	if err := s.lease.check(); err != nil {
		return 0, err
	}
	n, err := s.Source.ReadAt(ctx, b, off)
	if stale := s.lease.check(); stale != nil {
		clear(b)
		return 0, stale
	}
	return n, err
}
func (s *liveFrozenSource) RunAt(off, limit uint64) (sparse.Run, error) {
	return s.RunAtContext(context.Background(), off, limit)
}
func (s *liveFrozenSource) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	if err := s.enter(ctx); err != nil {
		return nil, err
	}
	defer s.leave()
	if err := s.lease.check(); err != nil {
		return nil, err
	}
	r, err := carrier.RunAtContext(ctx, s.Source, off, limit)
	if err != nil {
		return nil, err
	}
	return liveFrozenRun{s, r.Offset(), r.End(), r.Kind()}, nil
}
func (s *liveFrozenSource) TarStreamDigest(name string) ([32]byte, bool) {
	if provider, ok := s.Source.(tarstream.IdentityProvider); ok {
		return provider.TarStreamDigest(name)
	}
	return [32]byte{}, false
}
func (s *liveFrozenSource) PayloadCommitment() (uint64, [32]byte, bool) {
	if provider, ok := s.Source.(tarstream.IdentityProvider); ok {
		return provider.PayloadCommitment()
	}
	return s.Size(), [32]byte{}, false
}
func (s *liveFrozenSource) ArtifactCarrier() carrier.Info { return carrier.Of(s.Source) }

type liveFrozenRun struct {
	source     *liveFrozenSource
	start, end uint64
	kind       sparse.RunKind
}

func (r liveFrozenRun) Offset() uint64       { return r.start }
func (r liveFrozenRun) End() uint64          { return r.end }
func (r liveFrozenRun) Kind() sparse.RunKind { return r.kind }
func (r liveFrozenRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if off > r.end-r.start || uint64(len(b)) > r.end-r.start-off {
		return 0, errors.New("Live run read outside bounds")
	}
	if r.kind != sparse.Data {
		clear(b)
		return len(b), nil
	}
	return r.source.ReadAt(ctx, b, r.start+off)
}

func liveSourceIdentity(source sparse.Source) liveIdentity {
	if s, ok := source.(interface{ LiveIdentity() liveIdentity }); ok {
		return s.LiveIdentity()
	}
	return liveIdentity{}
}

func liveDiffIdentity(generation, checkpoint string, view *diffstore.View) liveIdentity {
	if view != nil && view.FrozenCaptureGeneration() != "" && view.FrozenCaptureGeneration() == generation {
		info := view.Info()
		return liveIdentity{CheckpointID: checkpoint, Anchor: fmt.Sprintf("checkpoint/%s/%s/%s", generation, info.DiffID, info.BaseID)}
	}
	if generation == "" || view == nil || view.FrozenGeneration() == 0 {
		return liveIdentity{}
	}
	info := view.Info()
	return liveIdentity{CheckpointID: checkpoint, Anchor: fmt.Sprintf("diff/%s/%s/%d/%s", generation, info.DiffID, view.FrozenGeneration(), info.BaseID)}
}

func liveMemoryIdentity(root *snapshotfile.Root) liveIdentity {
	if root.LocalCheckpoint == nil || root.LocalCheckpoint.Descriptor.MemoryID == "" {
		return liveIdentity{}
	}
	d := root.LocalCheckpoint.Descriptor
	return liveIdentity{CheckpointID: d.CheckpointID, Anchor: "memory/" + d.MemoryID}
}

func (p *Publisher) release(close func() error) error {
	if p.live != nil {
		p.live.retain(close)
		return nil
	}
	return close()
}

func (p *Publisher) openLiveFile(ctx context.Context, path string, ref manifest.Ref) (_ *OpenedFile, _ *liveFilePin, retErr error) {
	path, err := resolveFileTarget(path, ref, p.locations)
	if err != nil {
		return nil, nil, err
	}
	pin := p.live.pins[path]
	if pin == nil {
		pin, err = pinLiveFile(path)
		if err != nil {
			return nil, nil, err
		}
		p.live.pins[path] = pin
		p.live.retain(pin.Close)
	}
	if err := pin.check(); err != nil {
		return nil, nil, err
	}
	// Open the leased inode, not the pathname again. Its independent file
	// description does not hold the lease if a writer causes a lease break.
	file, err := os.Open(fmt.Sprintf("/proc/self/fd/%d", pin.file.Fd()))
	if err != nil {
		return nil, nil, err
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, nil, err
	}
	pool := newCheckpointFilePool()
	pool.entries[path] = &checkpointFileEntry{file: file, identity: info}
	p.live.retain(pool.Close)
	reader := &checkpointFileReader{pool: pool, path: path, identity: info}
	var magic [4]byte
	_, err = reader.ReadAt(magic[:], 0)
	if err != nil {
		return nil, nil, err
	}
	codec, required, err := p.storage.readCodec(ref.Location != "")
	if err != nil {
		return nil, nil, err
	}
	var opened *OpenedFile
	if magic == manifestBundleMagic {
		opened, err = openManifestBundle(ctx, path, ref, p.storage.cfg, p.storage.keyFn, p.storage.Fetcher(), p.locations, reader)
	} else {
		opened, err = openTarstream(path, ref, codec, required, reader)
	}
	if err != nil {
		return nil, nil, err
	}
	p.live.retain(opened.Close)
	return opened, pin, nil
}

func (p *Publisher) retainLiveOpened(opened *OpenedFile, pin *liveFilePin) fetch.Stream {
	identity := liveIdentity{}
	if key, ok := opened.RootManifestKey(); ok {
		identity.Anchor = "manifest/" + manifest.HexKey(key)
	} else {
		scheme, digest := opened.Digest()
		if digest != "" {
			identity.Anchor = scheme + "/" + digest
		}
	}
	return &liveFrozenSource{Source: opened, identity: identity, lease: pin}
}
