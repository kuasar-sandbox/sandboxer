package artifact

import (
	"context"
	"errors"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

// OpenOwnedSnapshot transfers both a private/borrowed storage view and stream
// to the opened root. Reader watchers finish before that storage view closes.
// Callers with a process-owned storage use its OpenSnapshot method instead.
func OpenOwnedSnapshot(ctx context.Context, storage *ProcessStorage, stream fetch.Stream, opts SnapshotOpenOptions) (*snapshotfile.Root, error) {
	if storage == nil || stream == nil {
		var err error
		if stream != nil {
			err = stream.Close()
		}
		if storage != nil {
			err = errors.Join(err, storage.Close())
		}
		return nil, errors.Join(errors.New("owned snapshot requires storage and stream"), err)
	}
	owner := &storageSnapshotOwner{stream: stream, storage: storage}
	return storage.OpenSnapshot(ctx, carrier.WithOwner(stream, owner), opts)
}

type storageSnapshotOwner struct {
	stream  fetch.Stream
	storage *ProcessStorage
	once    sync.Once
	err     error
}

func (s *storageSnapshotOwner) Close() error {
	s.once.Do(func() { s.err = errors.Join(s.stream.Close(), s.storage.Close()) })
	return s.err
}
