package memorycheckpoint

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"golang.org/x/sys/unix"
)

// FrozenObject is immutable capture evidence inside the Holder record. Source
// device/inode plus boot identity prevent accepting another inherited memfd of
// the same size. Captured means the producer committed while writes were frozen;
// a read-only FD alone cannot establish that fact for other writable mappings.
type FrozenObject struct {
	Descriptor       Descriptor               `json:"descriptor"`
	Producer         resource.ProcessIdentity `json:"producer"`
	Device           uint64                   `json:"device"`
	Inode            uint64                   `json:"inode"`
	SnapshotRef      string                   `json:"snapshot_ref"`
	SandboxRef       string                   `json:"sandbox_ref"`
	Captured         bool                     `json:"captured"`
	SourceClientID   string                   `json:"source_client_id,omitempty"`
	ControllerSocket string                   `json:"controller_socket,omitempty"`
	Capture          CaptureIdentity          `json:"capture"`
}

type CaptureIdentity struct {
	Run         RunIdentity `json:"run"`
	OperationID string      `json:"operation_id,omitempty"`
}

func (f FrozenObject) Validate() error {
	if (f.SourceClientID == "") != (f.ControllerSocket == "") || f.SourceClientID != "" && !resource.ValidClientID(f.SourceClientID) {
		return errors.New("memory checkpoint: incomplete managed source identity")
	}
	if f.Descriptor.Version != Version || f.Descriptor.Validate() != nil || f.Producer.Validate() != nil || !f.Captured || f.Inode == 0 || f.SnapshotRef == "" || f.SandboxRef == "" {
		return errors.New("memory checkpoint: invalid committed frozen object")
	}
	return nil
}

// CommitObject is called by the capture commit while the producer's write
// fence remains held. The holder ID is preallocated, independently of MEM_ID.
func CommitObject(directory, owner string, d Descriptor, file *os.File, snapshotRef, sandboxRef string) error {
	return CommitManagedObject(directory, owner, d, file, snapshotRef, sandboxRef, "", "")
}

// Managed identity is immutable routing information, never a quota or a
// settlement fact. It prevents omitting the required resource wrapper.
func CommitManagedObject(directory, owner string, d Descriptor, file *os.File, snapshotRef, sandboxRef, sourceCID, controller string, capture ...CaptureIdentity) error {
	if d.Version != Version || d.Validate() != nil || file == nil {
		return errors.New("memory checkpoint: invalid object commit")
	}
	producer, err := resource.IdentifyProcess(os.Getpid())
	if err != nil {
		return err
	}
	var st unix.Stat_t
	if err = unix.Fstat(int(file.Fd()), &st); err != nil {
		return err
	}
	f := FrozenObject{Descriptor: d, Producer: producer, Device: uint64(st.Dev), Inode: st.Ino, SnapshotRef: snapshotRef, SandboxRef: sandboxRef, Captured: true}
	f.SourceClientID, f.ControllerSocket = sourceCID, controller
	if len(capture) > 1 {
		return holder.ErrProtocol
	}
	if len(capture) == 1 {
		f.Capture = capture[0]
	}
	if err = f.Validate(); err != nil {
		return err
	}
	if err = ValidateInherited(file, f); err != nil {
		return err
	}
	description, err := json.Marshal(f)
	if err != nil {
		return err
	}
	store, err := holder.NewStore(directory)
	if err != nil {
		return err
	}
	metadata := holder.Metadata{Role: "memory", Entry: "memory", Size: d.Size, PayloadSize: d.Size}
	return store.Create(holder.Record{Version: holder.Version, ID: d.MemoryID, Owner: owner, Origin: holder.Origin{Kind: "memfd", Ref: d.MemoryID, Descriptor: description}, Metadata: &metadata})
}

func ReadObject(directory, id string) (FrozenObject, holder.Record, error) {
	var f FrozenObject
	if !validID(id) {
		return f, holder.Record{}, errors.New("memory checkpoint: invalid MEM_ID")
	}
	store, err := holder.NewStore(directory)
	if err != nil {
		return f, holder.Record{}, err
	}
	r, err := store.Read(id)
	if err != nil {
		return f, r, err
	}
	if r.Deleted {
		return f, r, holder.ErrDeleted
	}
	if r.Deleting {
		return f, r, holder.ErrDeleting
	}
	if r.Origin.Kind != "memfd" || r.Origin.Ref != id {
		return f, r, holder.ErrConflict
	}
	d := json.NewDecoder(bytes.NewReader(r.Origin.Descriptor))
	d.DisallowUnknownFields()
	if err = d.Decode(&f); err != nil {
		return f, r, err
	}
	if d.Decode(new(any)) != io.EOF || f.Descriptor.MemoryID != id {
		return f, r, holder.ErrConflict
	}
	return f, r, f.Validate()
}

func ResolveDescriptor(directory string, d Descriptor) (Descriptor, error) {
	if err := d.Validate(); err != nil {
		return Descriptor{}, err
	}
	if d.Version == Version {
		return d, nil
	}
	f, _, err := ReadObject(directory, d.MemoryID)
	return f.Descriptor, err
}

// ValidateInherited only inspects this process's explicitly inherited FD. It
// never reopens a descriptor from another process or accepts a writable handle.
func ValidateInherited(file *os.File, f FrozenObject) error {
	if file == nil || f.Validate() != nil {
		return holder.ErrConflict
	}
	flags, err := unix.FcntlInt(file.Fd(), unix.F_GETFL, 0)
	if err != nil || flags&unix.O_ACCMODE != unix.O_RDONLY {
		return errors.New("memory checkpoint: inherited source must be read-only")
	}
	seals, err := unix.FcntlInt(file.Fd(), unix.F_GET_SEALS, 0)
	if err != nil || seals&(unix.F_SEAL_GROW|unix.F_SEAL_SHRINK) != (unix.F_SEAL_GROW|unix.F_SEAL_SHRINK) {
		return errors.New("memory checkpoint: source geometry is not sealed")
	}
	name, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", file.Fd()))
	if err != nil || !strings.HasPrefix(name, "/memfd:") {
		return errors.New("memory checkpoint: inherited source is not a memfd")
	}
	var st unix.Stat_t
	if err = unix.Fstat(int(file.Fd()), &st); err != nil {
		return err
	}
	if uint64(st.Dev) != f.Device || st.Ino != f.Inode || st.Size < 0 || uint64(st.Size) != f.Descriptor.Size {
		return holder.ErrConflict
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(boot)) != f.Producer.BootID {
		return holder.ErrUnavailable
	}
	return nil
}

func ReadObjectMap(ctx context.Context, d Descriptor, open func(context.Context, string) (fetch.Stream, error)) (*memory.CaptureView, error) {
	if d.Version != Version || d.Validate() != nil {
		return nil, holder.ErrConflict
	}
	stream, err := open(ctx, d.MapRef)
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	n, err := mapBytes(d.Size)
	if err != nil {
		return nil, err
	}
	if stream.Size() != uint64(mapHeader+3*n) {
		return nil, errors.New("memory checkpoint: map carrier geometry mismatch")
	}
	data := make([]byte, mapHeader+3*n)
	if _, err = stream.ReadAt(ctx, data, 0); err != nil {
		return nil, err
	}
	return DecodeMap(data, d.Size)
}

type ObjectBacking struct {
	Map    *memory.CaptureView
	Reader io.ReaderAt
	source *holder.Source
}

func (b *ObjectBacking) Close() error { return b.source.Close() }

type objectReader struct{ source *holder.Source }

func (r objectReader) ReadAt(b []byte, off int64) (int, error) {
	if off < 0 {
		return 0, holder.ErrProtocol
	}
	return r.source.ReadAt(context.Background(), b, uint64(off))
}
func (r objectReader) ReadAtContext(ctx context.Context, b []byte, off int64) (int, error) {
	if off < 0 {
		return 0, holder.ErrProtocol
	}
	return r.source.ReadAt(ctx, b, uint64(off))
}

func OpenObject(ctx context.Context, d Descriptor, opts OpenOptions) (*ObjectBacking, error) {
	if err := d.Validate(); err != nil {
		return nil, err
	}
	if opts.OpenFile == nil {
		return nil, errors.New("memory checkpoint: missing carrier opener")
	}
	store, err := holder.NewStore(opts.Directory)
	if err != nil {
		return nil, err
	}
	guard, _, err := store.Protect(d.MemoryID)
	if err != nil {
		return nil, err
	}
	defer guard.Close()
	f, _, err := ReadObject(opts.Directory, d.MemoryID)
	if err != nil {
		return nil, err
	}
	if d.Version == Version && d.MemoryID != f.Descriptor.MemoryID {
		return nil, holder.ErrConflict
	}
	view, err := ReadObjectMap(ctx, f.Descriptor, opts.OpenFile)
	if err != nil {
		return nil, err
	}
	source, err := holder.Open(ctx, store, d.MemoryID, func(ctx context.Context, r holder.Record) (fetch.Stream, error) {
		return opts.OpenFile(ctx, r.LocalRef)
	})
	if err != nil {
		return nil, err
	}
	if source.Size() != f.Descriptor.Size {
		source.Close()
		return nil, holder.ErrConflict
	}
	return &ObjectBacking{Map: view, Reader: objectReader{source}, source: source}, nil
}
