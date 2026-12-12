// Package checkpoint binds all members of one frozen machine to one immutable
// capture decision. Content readiness and active-disk ownership are separate.
package checkpoint

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"golang.org/x/sys/unix"
)

type FileIdentity struct {
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
	Size   int64  `json:"size"`
}

func Identify(file *os.File) (FileIdentity, error) {
	if file == nil {
		return FileIdentity{}, holder.ErrConflict
	}
	var st unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &st); err != nil {
		return FileIdentity{}, err
	}
	return FileIdentity{uint64(st.Dev), st.Ino, st.Size}, nil
}
func (i FileIdentity) Verify(file *os.File) error {
	got, err := Identify(file)
	if err != nil {
		return err
	}
	if i != got || i.Inode == 0 {
		return holder.ErrConflict
	}
	return nil
}

type Disk struct {
	Generation uint64         `json:"generation"`
	ID         string         `json:"id"`
	Name       string         `json:"name"`
	Role       string         `json:"role"`
	Info       diffstore.Info `json:"info"`
	Data       FileIdentity   `json:"data"`
	Dirty      FileIdentity   `json:"dirty"`
}
type Parent struct {
	SandboxRef  string `json:"sandbox_ref"`
	SnapshotRef string `json:"snapshot_ref,omitempty"`
}
type Manifest struct {
	RuntimeClientID   string                           `json:"runtime_client_id,omitempty"`
	Version           int                              `json:"version"`
	ID                string                           `json:"id"`
	CheckpointID      string                           `json:"checkpoint_id"`
	Generation        string                           `json:"generation"`
	SandboxRef        string                           `json:"sandbox_ref"`
	SnapshotRef       string                           `json:"snapshot_ref,omitempty"`
	DirectoryIdentity string                           `json:"directory_identity"`
	Producer          resource.ProcessIdentity         `json:"producer"`
	Capture           memorycheckpoint.CaptureIdentity `json:"capture"`
	Disks             []Disk                           `json:"disks"`
	Memory            *holder.Record                   `json:"memory,omitempty"`
	Parents           []Parent                         `json:"parents,omitempty"`
}

func DiskID(group, diff string) string {
	b := sha256.Sum256([]byte(group + "\x00" + diff))
	return "disk-" + hex.EncodeToString(b[:])
}
func (g Manifest) Validate() error {
	if g.Version != 1 || !resource.ValidClientID(g.ID) || g.CheckpointID == "" || sandboxfile.ValidateCheckpointID(g.CheckpointID) != nil || g.Generation == "" || sandboxfile.ValidateFrozenGeneration(g.Generation) != nil || g.SandboxRef == "" || g.DirectoryIdentity == "" || g.Producer.Validate() != nil || len(g.Disks) == 0 {
		return holder.ErrConflict
	}
	run := g.Capture.Run
	if run.SandboxID == "" || (run.InstanceID == "") != (run.RunID == "") || (run.RunID != "" && g.Capture.OperationID == "") || (g.RuntimeClientID != "" && !resource.ValidClientID(g.RuntimeClientID)) {
		return holder.ErrConflict
	}
	if (g.Memory != nil) != (g.SnapshotRef != "") {
		return holder.ErrConflict
	}
	seen := map[string]bool{}
	names := map[string]bool{}
	for i, d := range g.Disks {
		if d.Generation == 0 || d.Role != "overlay" || d.Name == "" || d.ID != DiskID(g.ID, d.Info.DiffID) || seen[d.ID] || (i > 0 && names[d.Name]) || i == 0 && d.Name != "root" || sandboxfile.ValidateCheckpointID(d.Info.DiffID) != nil || d.Info.LogicalSize <= 0 || d.Info.LogicalSize%4096 != 0 || d.Data.Inode == 0 || (d.Dirty.Inode == 0 && d.Dirty != (FileIdentity{})) {
			return holder.ErrConflict
		}
		if (holder.Metadata{Role: d.Role, Entry: d.Role, Size: uint64(d.Info.LogicalSize), PayloadSize: uint64(d.Info.LogicalSize)}).Validate() != nil {
			return holder.ErrConflict
		}
		seen[d.ID] = true
		if i > 0 {
			names[d.Name] = true
		}
	}
	if g.Memory != nil {
		var f memorycheckpoint.FrozenObject
		if g.Memory.Owner != g.ID || g.Memory.Origin.Kind != "memfd" || json.Unmarshal(g.Memory.Origin.Descriptor, &f) != nil || f.Validate() != nil || f.Descriptor.MemoryID != g.Memory.ID || f.Descriptor.CheckpointID != g.CheckpointID || f.SnapshotRef != g.SnapshotRef || f.SandboxRef != g.SandboxRef || f.Capture != g.Capture {
			return holder.ErrConflict
		}
	}
	for _, p := range g.Parents {
		if p.SandboxRef == "" || p.SandboxRef == g.SandboxRef {
			return holder.ErrConflict
		}
	}
	return nil
}
func (g Manifest) diskRecord(d Disk) holder.Record {
	descriptor, _ := json.Marshal(d)
	m := holder.Metadata{Role: d.Role, Entry: d.Role, Size: uint64(d.Info.LogicalSize), PayloadSize: uint64(d.Info.LogicalSize)}
	return holder.Record{Version: holder.Version, ID: d.ID, Owner: g.ID, Origin: holder.Origin{Kind: "disk", Ref: g.ID, Binding: g.CheckpointID, Descriptor: descriptor}, Metadata: &m}
}

// Commit is the irreversible capture decision. Members are deterministic
// projections and can be repaired after an interrupted commit, never recaptured.
func Commit(directory string, g Manifest) error {
	if err := g.Validate(); err != nil {
		return err
	}
	records, err := holder.NewStore(directory)
	if err != nil {
		return err
	}
	b, err := json.Marshal(g)
	if err != nil {
		return err
	}
	return records.Create(holder.Record{Version: holder.Version, ID: g.ID, Owner: g.ID, Origin: holder.Origin{Kind: "checkpoint", Ref: g.ID, Descriptor: b}})
}
func Read(directory, id string) (Manifest, holder.Record, error) {
	g, r, err := ReadRecord(directory, id)
	if err == nil && (r.Deleted || r.Deleting) {
		err = holder.ErrDeleted
	}
	return g, r, err
}

// ReadRecord retains retirement evidence after logical deletion.
func ReadRecord(directory, id string) (Manifest, holder.Record, error) {
	var g Manifest
	records, err := holder.NewStore(directory)
	if err != nil {
		return g, holder.Record{}, err
	}
	r, err := records.Read(id)
	if err != nil {
		return g, r, err
	}
	if r.Origin.Kind != "checkpoint" || r.Origin.Ref != id || r.Owner != id {
		return g, r, holder.ErrConflict
	}
	decoder := json.NewDecoder(bytes.NewReader(r.Origin.Descriptor))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&g); err != nil {
		return g, r, err
	}
	if decoder.Decode(new(any)) != io.EOF || g.ID != id {
		return g, r, holder.ErrConflict
	}
	return g, r, g.Validate()
}
func (g Manifest) EnsureMembers(directory string) error {
	if err := g.Validate(); err != nil {
		return err
	}
	committed, _, err := Read(directory, g.ID)
	if err != nil {
		return err
	}
	a, _ := json.Marshal(committed)
	b, _ := json.Marshal(g)
	if !bytes.Equal(a, b) {
		return holder.ErrConflict
	}
	store, err := holder.NewStore(directory)
	if err != nil {
		return err
	}
	ensure := func(record holder.Record) error {
		old, err := store.Read(record.ID)
		if errors.Is(err, os.ErrNotExist) {
			return store.Create(record)
		}
		if err != nil {
			return err
		}
		a, _ := json.Marshal(old.Origin)
		b, _ := json.Marshal(record.Origin)
		if !bytes.Equal(a, b) || old.Deleting {
			return holder.ErrConflict
		}
		return nil
	}
	for _, d := range g.Disks {
		if err = ensure(g.diskRecord(d)); err != nil {
			return err
		}
	}
	if g.Memory != nil {
		return ensure(*g.Memory)
	}
	return nil
}

type State struct {
	SaveError  error
	Readable   bool
	DisksLocal bool
	AllLocal   bool
}

func (g Manifest) State(directory string) (State, error) {
	store, err := holder.NewStore(directory)
	if err != nil {
		return State{}, err
	}
	return g.state(store.Read)
}

func (g Manifest) state(read func(string) (holder.Record, error)) (State, error) {
	result := State{Readable: true, DisksLocal: true, AllLocal: true}
	ids := []string{}
	for _, d := range g.Disks {
		ids = append(ids, d.ID)
	}
	if g.Memory != nil {
		ids = append(ids, g.Memory.ID)
	}
	for i, id := range ids {
		record, err := read(id)
		if errors.Is(err, os.ErrNotExist) {
			// Commit precedes deterministic member creation. A missing member
			// is pending content, never evidence that the capture did not commit.
			result.Readable, result.AllLocal = false, false
			if i < len(g.Disks) {
				result.DisksLocal = false
			}
			continue
		}
		if err != nil {
			return State{}, err
		}
		expected := g.Memory
		if i < len(g.Disks) {
			disk := g.diskRecord(g.Disks[i])
			expected = &disk
		}
		validate := func(r holder.Record) error {
			a, _ := json.Marshal(expected.Origin)
			b, _ := json.Marshal(r.Origin)
			// Owner is a mutable writer claim; the immutable origin binds content.
			if r.ID != expected.ID || !bytes.Equal(a, b) {
				return holder.ErrConflict
			}
			if r.Deleting || r.Deleted {
				return errors.Join(holder.ErrUnavailable, holder.ErrDeleted)
			}
			return nil
		}
		readable := false
		for {
			if err := validate(record); err != nil {
				return State{}, err
			}
			if record.Complete {
				readable = true
				break
			}
			if record.Provider == nil || record.Provider.Peer == nil {
				break
			}
			peer := *record.Provider.Peer
			alive, err := peer.Alive()
			if err != nil {
				return State{}, err
			}
			if alive {
				readable = true
				break
			}
			// Completion is committed before the provider exits. Re-read only after
			// observing that exit so an old pending snapshot cannot become false loss.
			next, err := read(id)
			if err != nil {
				return State{}, err
			}
			if err = validate(next); err != nil {
				return State{}, err
			}
			record = next
			if record.Complete {
				readable = true
				break
			}
			if record.Provider == nil || record.Provider.Peer == nil || *record.Provider.Peer == peer {
				break
			}
			// A replacement provider must be checked independently of its predecessor.
		}
		result.Readable = result.Readable && readable
		if !record.Complete {
			if record.Error != "" && i < len(g.Disks) {
				result.SaveError = errors.Join(result.SaveError, fmt.Errorf("checkpoint disk %s save: %s", id, record.Error))
			}
			result.AllLocal = false
			if i < len(g.Disks) {
				result.DisksLocal = false
			}
		}
	}
	return result, nil
}

type DiskVersion struct {
	Version      int    `json:"version"`
	GroupID      string `json:"group_id"`
	DiffID       string `json:"diff_id"`
	CheckpointID string `json:"checkpoint_id"`
	Generation   uint64 `json:"generation"`
}

func (d DiskVersion) Ref() string { return "@kuasar.disk." + DiskID(d.GroupID, d.DiffID) }
func (g Manifest) ReadVersion(d Disk, r holder.Record) (DiskVersion, error) {
	var v DiskVersion
	if r.Origin.Kind != "disk" || r.ID != d.ID || r.Origin.Ref != g.ID || r.Origin.Binding != g.CheckpointID || !r.Complete {
		return v, holder.ErrConflict
	}
	if err := json.Unmarshal(r.Evidence, &v); err != nil {
		return v, err
	}
	if v.Version != 1 || v.GroupID != g.ID || v.DiffID != d.Info.DiffID || v.CheckpointID != g.CheckpointID || v.Generation != d.Generation || r.LocalRef != v.Ref() {
		return v, holder.ErrConflict
	}
	return v, nil
}

type Successor struct {
	LostRuns []string                 `json:"lost_runs,omitempty"`
	Phase    string                   `json:"phase"`
	Released bool                     `json:"released,omitempty"`
	RunID    string                   `json:"run_id"`
	Process  resource.ProcessIdentity `json:"process"`
	Token    string                   `json:"token"`
}

func ClaimSuccessor(directory, id, run string) (Successor, error) {
	var successor Successor
	if run == "" {
		return successor, holder.ErrConflict
	}
	g, _, err := Read(directory, id)
	if err != nil {
		return successor, err
	}
	process, err := resource.IdentifyProcess(os.Getpid())
	if err != nil {
		return successor, err
	}
	token, err := resource.NewClientID()
	if err != nil {
		return successor, err
	}
	store, err := holder.NewStore(directory)
	if err != nil {
		return successor, err
	}
	err = store.Update(g.ID, g.ID, func(r *holder.Record) error {
		if len(r.Evidence) != 0 {
			if err := json.Unmarshal(r.Evidence, &successor); err != nil {
				return err
			}
			if successor.RunID == run && successor.Process == process && !successor.Released {
				return nil
			}
			alive, err := successor.Process.Alive()
			if err != nil {
				return err
			}
			if alive && !successor.Released {
				return diffstore.ErrBusy
			}
		}
		lost := append([]string(nil), successor.LostRuns...)
		if successor.RunID != "" && successor.Phase != "owned" {
			lost = append(lost, successor.RunID)
		}
		successor = Successor{RunID: run, Process: process, Token: token, Phase: "pending", LostRuns: lost}
		r.Evidence, _ = json.Marshal(successor)
		return nil
	})
	return successor, err
}
func CheckSuccessor(directory, id string, expected Successor) error {
	_, r, err := Read(directory, id)
	if err != nil {
		return err
	}
	var actual Successor
	if json.Unmarshal(r.Evidence, &actual) != nil || !actual.sameClaim(expected) || actual.Released {
		return holder.ErrStale
	}
	alive, err := actual.Process.Alive()
	if err != nil || !alive {
		return errors.Join(holder.ErrStale, err)
	}
	return nil
}
func ReleaseSuccessor(directory, id string, expected Successor) error {
	store, err := holder.NewStore(directory)
	if err != nil {
		return err
	}
	return store.Update(id, id, func(r *holder.Record) error {
		var actual Successor
		if json.Unmarshal(r.Evidence, &actual) != nil || !actual.sameClaim(expected) {
			return holder.ErrStale
		}
		actual.Released = true
		if actual.Phase == "pending" {
			actual.Phase = "aborted"
		}
		r.Evidence, _ = json.Marshal(actual)
		return nil
	})
}
func (g Manifest) DiskByID(id string) (Disk, error) {
	for _, d := range g.Disks {
		if d.Info.DiffID == id {
			return d, nil
		}
	}
	return Disk{}, fmt.Errorf("%w: disk %s is not in capture", holder.ErrConflict, id)
}

func (i FileIdentity) VerifyInode(file *os.File) error {
	got, err := Identify(file)
	if err != nil {
		return err
	}
	if i.Device != got.Device || i.Inode != got.Inode || i.Inode == 0 {
		return holder.ErrConflict
	}
	return nil
}

func (s Successor) sameClaim(other Successor) bool {
	return s.RunID == other.RunID && s.Process == other.Process && s.Token == other.Token
}

// SetSuccessorPhase records ownership independently of content completion.
func SetSuccessorPhase(directory, id string, expected Successor, phase string) error {
	if phase != "owned" && phase != "failed" {
		return holder.ErrConflict
	}
	store, err := holder.NewStore(directory)
	if err != nil {
		return err
	}
	return store.Update(id, id, func(r *holder.Record) error {
		var actual Successor
		if json.Unmarshal(r.Evidence, &actual) != nil || !actual.sameClaim(expected) || actual.Released {
			return holder.ErrStale
		}
		if actual.Phase != "pending" && actual.Phase != phase && !(actual.Phase == "owned" && phase == "failed") {
			return holder.ErrConflict
		}
		actual.Phase = phase
		r.Evidence, _ = json.Marshal(actual)
		return nil
	})
}

// CheckRunOwnership prevents offline reset/export from treating an aborted
// successor cache as durable current disks. It grants no writer permission.
func CheckRunOwnership(directory, run string) error {
	store, err := holder.NewStore(directory)
	if err != nil {
		return err
	}
	records, err := store.Records()
	if err != nil {
		return err
	}
	for _, r := range records {
		if r.Origin.Kind != "checkpoint" || len(r.Evidence) == 0 {
			continue
		}
		var s Successor
		if json.Unmarshal(r.Evidence, &s) != nil {
			return holder.ErrConflict
		}
		for _, lost := range s.LostRuns {
			if lost == run {
				return holder.ErrUnavailable
			}
		}
		if s.RunID == run && s.Phase != "owned" {
			return holder.ErrUnavailable
		}
	}
	return nil
}

// CheckUnclaimed prevents a local reopen from bypassing an earlier live successor.
// Writer acquisition must repeat this check under the directory owner. New v3
// successors use ClaimSuccessor even when every member is already local.
func CheckUnclaimed(directory, id string) error {
	_, r, err := Read(directory, id)
	if err != nil {
		return err
	}
	if len(r.Evidence) == 0 {
		return nil
	}
	var claim Successor
	if err := json.Unmarshal(r.Evidence, &claim); err != nil {
		return err
	}
	if claim.Released {
		return nil
	}
	alive, err := claim.Process.Alive()
	if err != nil {
		return err
	}
	if alive {
		return diffstore.ErrBusy
	}
	return nil
}
