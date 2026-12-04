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

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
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
	layers := []savedDiskLayer{{Stream: borrowedMemorySource{input.Upper}, size: input.Upper.Size()}}
	if input.Disk.Base != "" {
		parent := input.Disk
		// The immutable lower may predate a capacity increase. Its captured
		// upper fixes the output capacity; the lower is not a new slot binding.
		parent.Binding = nil
		cfg := &config.PortableSandboxConfig{Boot: config.PortableBootConfig{Disks: []config.PortableDiskConfig{parent}}}
		older, err := p.openSavedDisk(ctx, cfg, nil, publishScope{relativeDir: input.Directory, fetcher: s.Fetcher()}, parent.Name, input.Upper.Size())
		if err != nil {
			return out, err
		}
		layers = append(layers, older...)
	}
	defer func() { retErr = errors.Join(retErr, closeDiskLayers(layers)) }()
	size := int64(input.Upper.Size())
	if len(layers) > config.MaxPortableLayerRefs+1 {
		streams := make([]fetch.Stream, len(layers))
		for i, l := range layers {
			if l.Stream == nil {
				st, _, err := p.open(ctx, l.portable, publishScope{relativeDir: input.Directory, fetcher: s.Fetcher()})
				if err != nil {
					return out, err
				}
				if st.Size() > uint64(size) {
					return out, errors.Join(errors.New("saved parent exceeds captured disk capacity"), st.Close())
				}
				layers[i].Stream = st
			}
			streams[i] = layers[i].Stream
		}
		layers = []savedDiskLayer{{Stream: fetch.NewLayered(streams...), size: uint64(size)}}
	}
	var refs []string
	if target.Mode == ctl.SnapshotModeBundle {
		var err error
		refs, err = s.deliverDiskLayers(ctx, diskPublishInput{Mode: target.Mode, Target: PublicationTarget{Kind: PublicationDirectory, Directory: target.Directory}, RefLocations: input.RefLocations}, layers)
		if err != nil {
			return out, err
		}
	} else {
		if err := ensurePublishDirectory(target.Directory); err != nil {
			return out, err
		}
		sink := snapshot.NewFileSink(target.Directory, "disk", s.LocalCodec(), s.LocalRequired(), nil)
		for _, l := range layers {
			ref := l.portable
			if ref == "" {
				var err error
				ref, _, err = sink.AbsorbOverlaySource(ctx, l.Stream)
				if err != nil {
					return out, errors.Join(err, sink.Close())
				}
			}
			public, err := PublicRef(ref)
			if err != nil {
				return out, errors.Join(err, sink.Close())
			}
			refs = append(refs, public)
		}
		if err := sink.Close(); err != nil {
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
