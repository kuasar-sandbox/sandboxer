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

func (s *ProcessStorage) CaptureDisk(ctx context.Context, input DiskCaptureSource, target LocalCaptureTarget) (out DiskCaptureResult, retErr error) {
	if input.Upper == nil || input.Disk.Unbound() {
		return out, ErrDiskUnbound
	}
	if input.Disk.Overlay != nil {
		return out, ErrDiskLayout
	}
	if !filepath.IsAbs(target.Directory) {
		return out, errors.New("capture directory must be absolute")
	}
	if target.Mode == "" {
		target.Mode = ctl.SnapshotModeLocal
	}
	if target.Mode != ctl.SnapshotModeLocal && target.Mode != ctl.SnapshotModeBundle {
		return out, errors.New("capture mode must be local or bundle")
	}
	if err := diffstore.ValidateWritableSize(int64(input.Upper.Size())); err != nil {
		return out, err
	}
	if input.Disk.Binding != nil && input.Disk.Binding.SizeBytes != int64(input.Upper.Size()) {
		return out, errors.New("capture disk capacity differs from binding")
	}
	p := newPublisher(s, input.RefLocations, nil, nil)
	scope := publishScope{relativeDir: input.Directory, fetcher: s.Fetcher()}
	layers, err := p.openDiskLayers(ctx, input.Disk, scope, borrowedMemorySource{input.Upper})
	if err != nil {
		return out, err
	}
	defer func() { retErr = errors.Join(retErr, closeDiskLayers(layers)) }()
	size := int64(input.Upper.Size())
	delivery := diskPublishInput{Mode: target.Mode, Target: PublicationTarget{Kind: PublicationDirectory, Directory: target.Directory}, RefLocations: input.RefLocations}
	var refs []string
	if target.Mode == ctl.SnapshotModeLocal {
		// The new upper (or compacted captured view) keeps the ordinary local
		// receiver's single source pass. Existing parents are copied separately
		// so their carriers are independent of this capture's encoding mode.
		if err := ensurePublishDirectory(target.Directory); err != nil {
			return out, err
		}
		sink := snapshot.NewFileSink(target.Directory, "disk", s.LocalCodec(), s.LocalRequired(), nil)
		ref, _, writeErr := sink.AbsorbOverlaySource(ctx, layers[0].Stream)
		if err := errors.Join(writeErr, sink.Close()); err != nil {
			return out, err
		}
		ref, err = PublicRef(ref)
		if err != nil {
			return out, err
		}
		parents, err := s.deliverDiskLayers(ctx, delivery, layers[1:])
		if err != nil {
			return out, err
		}
		refs = append([]string{ref}, parents...)
	} else {
		refs, err = s.deliverDiskLayers(ctx, delivery, layers)
		if err != nil {
			return out, err
		}
	}
	out.Disk = DiskV1{Kind: "disk", Version: 1, Size: &size, Base: refs[0], BaseFromRefs: refs[1:]}
	data, err := json.Marshal(out.Disk)
	if err != nil {
		return out, err
	}
	name := fmt.Sprintf("%x.disk.json", sha256.Sum256(data))
	out.Path, err = writeCaptureDescriptor(ctx, target.Directory, name, data)
	return out, err
}

func writeCaptureDescriptor(ctx context.Context, directory, name string, data []byte) (string, error) {
	if err := ensurePublishDirectory(directory); err != nil {
		return "", err
	}
	path := filepath.Join(directory, name)
	target := newLocationPublishTarget("", directory, nil, false, nil)
	validator := func(file locationReadFile, info os.FileInfo) error {
		if !info.Mode().IsRegular() {
			return errLocationFinalNonRegular
		}
		if info.Size() != int64(len(data)) {
			return errLocationFinalMismatch
		}
		actual := make([]byte, len(data))
		if _, err := io.ReadFull(io.NewSectionReader(file, 0, info.Size()), actual); err != nil {
			return err
		}
		if !bytes.Equal(actual, data) {
			return errLocationFinalMismatch
		}
		return ctx.Err()
	}
	reuser := bundleSourceWriter{retry: target.retry}
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		file, err := target.fs.createExclusive(path)
		if os.IsExist(err) {
			err = reuser.reuseFinal(ctx, target, path, validator)
			if errors.Is(err, errLocationFinalVanished) {
				continue
			}
			if err != nil {
				return "", err
			}
			return path, nil
		}
		if err != nil {
			return "", err
		}
		err = target.commitFreshLocationFile(file, path, func(dst locationWriteFile) error {
			_, err := dst.Write(data)
			return errors.Join(err, ctx.Err())
		}, validator)
		if err != nil {
			return "", err
		}
		return path, nil
	}
}
