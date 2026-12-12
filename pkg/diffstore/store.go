package diffstore

import (
	"context"
	"os"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore/internal/versioned"
)

// Store is the versioned engine handle for offline import and administration.
// Live disks must use Disk's checkpoint boundary, never a second Store owner.
type Store = versioned.Store
type Options = versioned.Options
type Info = versioned.Info
type Page = versioned.Page
type Stats = versioned.Stats
type View = versioned.View
type DirectoryOwner = versioned.DirectoryOwner
type GCState = versioned.GCState
type GCResult = versioned.GCResult

const (
	Complete         = versioned.Complete
	More             = versioned.More
	BlockedByReaders = versioned.BlockedByReaders
)

const PageSize = versioned.PageSize
const MaxBatchPages = versioned.MaxBatchPages
const MaxPresencePages = versioned.MaxPresencePages

var (
	ErrBusy               = versioned.ErrBusy
	ErrExists             = versioned.ErrExists
	ErrFormat             = versioned.ErrFormat
	ErrNotExist           = versioned.ErrNotExist
	ErrRetired            = versioned.ErrRetired
	ErrPlaintextForbidden = versioned.ErrPlaintextForbidden
	ErrEncryptionRequired = versioned.ErrEncryptionRequired
	ErrAuthentication     = versioned.ErrAuthentication
)

func Create(path string, o Options) (*Store, error) { return versioned.Create(path, o) }
func Open(path string, o Options) (*Store, error)   { return versioned.Open(path, o) }
func OpenMetadata(path string) (*Store, error)      { return versioned.OpenMetadata(path) }
func Probe(path string) (Info, error)               { return versioned.Probe(path) }
func OpenExport(ctx context.Context, path, id string, key *[32]byte) (*View, error) {
	return versioned.OpenExport(ctx, path, id, key)
}

// InspectExport validates only the exact named version identity, never payload.
func InspectExport(ctx context.Context, path, id string) (Info, uint64, error) {
	return versioned.InspectExport(ctx, path, id)
}

func NewDiffID() string                                  { return versioned.NewDiffID() }
func LockDirectory(path string) (*DirectoryOwner, error) { return versioned.LockDirectory(path) }
func LockExistingDirectory(path string) (*DirectoryOwner, error) {
	return versioned.LockExistingDirectory(path)
}

var ErrFrozenWriter = versioned.ErrFrozenWriter

func AdoptWriter(path string, data, lock *os.File, opts Options) (*Store, error) {
	return versioned.AdoptWriter(path, data, lock, opts)
}
func AdoptDirectory(path, identity string, file *os.File) (*DirectoryOwner, error) {
	return versioned.AdoptDirectory(path, identity, file)
}

func NewFrozenView(source ExportView, info Info, capture string, physical uint64) (*View, error) {
	return versioned.NewFrozenView(source, info, capture, physical)
}
