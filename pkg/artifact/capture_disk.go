package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"golang.org/x/sys/unix"
)

// DiskCaptureSource borrows a frozen active upper and its exact immutable graph.
// The caller owns the freeze window, including all reads performed here.
type DiskCaptureSource struct {
	Upper        sparse.Source
	Disk         config.PortableDiskConfig
	Directory    string
	RefLocations config.RefLocations
}
type LocalCaptureTarget struct{ Directory, Mode string }
type DiskCaptureResult struct {
	Disk DiskV1
	Path string
}

// LocalDiskCapture owns the receiver for one ordinary disk capture. Preparing
// it fixes Bundle admission and encoding before the live guest freezes.
type LocalDiskCapture struct {
	storage   *ProcessStorage
	directory string
	mode      string
	sink      snapshot.ArtifactSink
}

func (s *ProcessStorage) newLocalCaptureSink(ctx context.Context, target LocalCaptureTarget, id string) (snapshot.ArtifactSink, error) {
	if !filepath.IsAbs(target.Directory) {
		return nil, errors.New("capture directory must be absolute")
	}
	switch target.Mode {
	case "", ctl.SnapshotModeLocal:
		if err := ensurePublishDirectory(target.Directory); err != nil {
			return nil, err
		}
		return snapshot.NewFileSink(target.Directory, id, s.LocalCodec(), s.LocalRequired(), nil), nil
	case ctl.SnapshotModeBundle:
		cfg := s.ManifestConfig()
		if cfg == nil {
			return nil, errors.New("bundle capture requires manifest configuration")
		}
		admission, err := cfg.WriteAdmission(ctx)
		if err != nil {
			return nil, err
		}
		key := s.CustomerKeyFunc()
		if err := ValidateSingleRootBundlePublication(cfg, key, admission); err != nil {
			return nil, err
		}
		if err := ensurePublishDirectory(target.Directory); err != nil {
			return nil, err
		}
		return snapshot.NewPlannedBundleSink(target.Directory, id, cfg, key, admission, nil, nil)
	default:
		return nil, errors.New("capture mode must be local or bundle")
	}
}

// NewLocalDiskCapture prepares an ordinary receiver. Always close it, including
// when the freeze or capture fails before a descriptor is committed.
func (s *ProcessStorage) NewLocalDiskCapture(ctx context.Context, target LocalCaptureTarget) (*LocalDiskCapture, error) {
	sink, err := s.newLocalCaptureSink(ctx, target, "disk")
	if err != nil {
		return nil, err
	}
	return &LocalDiskCapture{storage: s, directory: target.Directory, mode: target.Mode, sink: sink}, nil
}

func (c *LocalDiskCapture) Close() error { return c.sink.Close() }

func (input DiskCaptureSource) validate() error {
	if input.Upper == nil || input.Disk.Unbound() {
		return ErrDiskUnbound
	}
	if input.Disk.Overlay != nil {
		return ErrDiskLayout
	}
	if err := diffstore.ValidateWritableSize(int64(input.Upper.Size())); err != nil {
		return err
	}
	if input.Disk.Binding != nil && input.Disk.Binding.SizeBytes != int64(input.Upper.Size()) {
		return errors.New("capture disk capacity differs from binding")
	}
	return nil
}

func (s *ProcessStorage) CaptureDisk(ctx context.Context, input DiskCaptureSource, target LocalCaptureTarget) (_ DiskCaptureResult, retErr error) {
	if err := input.validate(); err != nil {
		return DiskCaptureResult{}, err
	}
	c, err := s.NewLocalDiskCapture(ctx, target)
	if err != nil {
		return DiskCaptureResult{}, err
	}
	defer func() { retErr = errors.Join(retErr, c.Close()) }()
	return c.Capture(ctx, input)
}

// Capture consumes the fixed active upper and selected immutable layers once.
func (c *LocalDiskCapture) Capture(ctx context.Context, input DiskCaptureSource) (out DiskCaptureResult, retErr error) {
	if err := input.validate(); err != nil {
		return out, err
	}
	p := newPublisher(c.storage, input.RefLocations, nil, nil)
	scope := publishScope{relativeDir: input.Directory, fetcher: c.storage.Fetcher()}
	layers, err := p.openDiskLayers(ctx, input.Disk, scope, borrowedMemorySource{input.Upper})
	if err != nil {
		return out, err
	}
	defer func() { retErr = errors.Join(retErr, closeDiskLayers(layers)) }()
	// The new frozen upper uses the prepared ordinary receiver once. Existing
	// parents are independent artifacts and retain their own carrier/identity.
	ref, _, err := c.sink.AbsorbOverlaySource(ctx, layers[0].Stream)
	if err != nil {
		return out, err
	}
	parents, err := c.storage.deliverDiskLayers(ctx, diskPublishInput{
		Mode: c.mode, Target: PublicationTarget{Kind: PublicationDirectory, Directory: c.directory},
		RefLocations: input.RefLocations,
	}, layers[1:])
	if err != nil {
		return out, err
	}
	if bundle, ok := c.sink.(*snapshot.BundleSink); ok {
		if _, err := bundle.CommitDisk(ctx, []string{ref}); err != nil {
			return out, err
		}
		ref, _, err = snapshot.CommittedArtifactRef(bundle, ref, "")
		if err != nil {
			return out, err
		}
	}
	ref, err = PublicRef(ref)
	if err != nil {
		return out, err
	}
	refs := append([]string{ref}, parents...)
	size := int64(input.Upper.Size())
	out.Disk = DiskV1{Kind: "disk", Version: 1, Size: &size, Base: refs[0], BaseFromRefs: refs[1:]}
	data, err := json.Marshal(out.Disk)
	if err != nil {
		return out, err
	}
	name := fmt.Sprintf("%x.disk.json", sha256.Sum256(data))
	out.Path, err = writeCaptureDescriptor(ctx, c.directory, name, data)
	return out, err
}

func writeCaptureDescriptor(ctx context.Context, directory, name string, data []byte) (string, error) {
	path := filepath.Join(directory, name)
	_, err := commitLocalCaptureDescriptor(ctx, path, data)
	if err != nil {
		return "", err
	}
	return path, nil
}

// The no-replace rename is the checkpoint root submission boundary. A
// descriptor failure while preparing its local temporary file is reversible.
func commitLocalCaptureDescriptor(ctx context.Context, path string, data []byte) (attempted bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".capture-descriptor-*")
	if err != nil {
		return false, err
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(0o644); err != nil {
		return false, errors.Join(err, tmp.Close())
	}
	_, err = tmp.Write(data)
	if err = errors.Join(err, tmp.Close(), ctx.Err()); err != nil {
		return false, err
	}
	err = unix.Renameat2(unix.AT_FDCWD, tmp.Name(), unix.AT_FDCWD, path, unix.RENAME_NOREPLACE)
	if !errors.Is(err, unix.EEXIST) {
		return true, err
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return true, err
	}
	f := os.NewFile(uintptr(fd), path)
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return true, err
	}
	if !info.Mode().IsRegular() || info.Size() != int64(len(data)) {
		return true, errors.New("existing capture descriptor has different content")
	}
	actual, err := io.ReadAll(io.LimitReader(f, int64(len(data))+1))
	if err != nil {
		return true, err
	}
	if !bytes.Equal(actual, data) {
		return true, errors.New("existing capture descriptor has different content")
	}
	return true, ctx.Err()
}
