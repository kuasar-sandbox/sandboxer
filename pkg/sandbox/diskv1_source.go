package sandbox

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
)

// OpenDiskV1Source prepares the identical read-only source for cold launch
// and for a running slot. The caller owns the returned base reader; template
// is a canonical initialization URI accepted by PrepareDiffWithStorage. Raw file templates retain the historical
// expanded absolute file URI; identified sources retain their lookup qualifiers.
func OpenDiskV1Source(ctx context.Context, spec config.DiskV1, storage *artifact.ProcessStorage, locations config.RefLocations, opts ...diffstore.DiskOption) (base diffstore.BlockReader, size int64, template string, err error) {
	return openDiskV1Source(ctx, spec, storage, locations, nil, opts...)
}

// A private writer consumes its provisioning template only once. Keep
// immutable parents readable on reopen, even after the seed has been removed.
func openColdDiskSource(ctx context.Context, disk config.DiskConfig, writerURI string, storage *artifact.ProcessStorage, locations config.RefLocations, opts ...diffstore.DiskOption) (diffstore.BlockReader, int64, string, error) {
	source := disk.SourceDefinition()
	if writerURI != "" {
		scheme, path, ok := config.SchemeAndPath(writerURI)
		if !ok || scheme != "file" {
			return nil, 0, "", fmt.Errorf("invalid diff URI %q", writerURI)
		}
		exists, err := existingDiff(path)
		if err != nil {
			return nil, 0, "", err
		}
		if exists {
			capacity, err := diffstore.ExistingDiffCapacity(path, opts...)
			if err != nil {
				return nil, 0, "", err
			}
			if source.Size != nil && capacity != *source.Size {
				return nil, 0, "", fmt.Errorf("%w: existing writer capacity %d differs from requested size %d", ctl.ErrDiskCapacity, capacity, *source.Size)
			}
			// The optional assertion refers to the complete seed, which may be
			// larger than its immutable base. It does not describe that base alone.
			source.DiffTemplate = ""
			source.Size = nil
			if source.Base == "" {
				return nil, capacity, "", nil
			}
			base, baseSize, _, err := OpenDiskV1Source(ctx, source, storage, locations, opts...)
			if err == nil && baseSize > capacity {
				err = fmt.Errorf("%w: existing writer is smaller than base", ctl.ErrDiskCapacity)
				if base != nil {
					err = errors.Join(err, base.Close())
					base = nil
				}
			}
			return base, capacity, "", err
		}
	}
	if source.Base == "" && source.DiffTemplate == "" {
		return nil, 0, "", nil
	}
	return OpenDiskV1Source(ctx, source, storage, locations, opts...)
}

// When resolved is supplied, record immutable identities from the very file
// handles backing the live reader, including a selected non-root Bundle member.
func openDiskV1Source(ctx context.Context, spec config.DiskV1, storage *artifact.ProcessStorage, locations config.RefLocations, resolved *config.DiskV1, opts ...diffstore.DiskOption) (base diffstore.BlockReader, size int64, template string, err error) {
	if spec, err = spec.NormalizeCreate(); err != nil {
		return
	}
	if storage == nil {
		return nil, 0, "", errors.New("disk: storage is required")
	}
	if resolved != nil {
		*resolved = spec
		resolved.BaseFromRefs = slices.Clone(spec.BaseFromRefs)
	}
	var streams []fetch.Stream
	defer func() {
		if err != nil {
			for _, s := range streams {
				err = errors.Join(err, s.Close())
			}
		}
	}()
	if spec.Base != "" {
		for i, raw := range append([]string{spec.Base}, spec.BaseFromRefs...) {
			r, _ := manifest.ParseBaseRef(raw)
			var s fetch.Stream
			ref := r
			var err error
			if i > 0 && resolved == nil && r.Scheme == manifest.RefSchemeLive {
				s, err = storage.DeferLiveDiskBase(ctx, r, uint64(size), func(ctx context.Context) (fetch.Stream, error) {
					stream, _, err := openPureLayer(ctx, r, storage, locations, false)
					return stream, err
				})
			} else {
				s, ref, err = openPureLayer(ctx, r, storage, locations, resolved != nil)
			}
			if err != nil {
				return nil, 0, "", fmt.Errorf("disk layer %d: %w", i, err)
			}
			if resolved != nil {
				if i == 0 {
					resolved.Base = ref.String()
				} else {
					resolved.BaseFromRefs[i-1] = ref.String()
				}
			}
			streams = append(streams, s)
			if i == 0 {
				size = int64(s.Size())
			}
			if s.Size() > uint64(size) || size <= 0 {
				return nil, 0, "", fmt.Errorf("%w: disk layer exceeds top logical capacity", ctl.ErrDiskCapacity)
			}
		}
	}
	if spec.DiffTemplate != "" {
		ref, _ := config.ParseDiffTemplate(spec.DiffTemplate)
		if ref.Kind == config.DiffTemplateMkfs && len(streams) != 0 {
			return nil, 0, "", errors.New("mkfs template requires a writable device without a COW base")
		}
		capacity, e := TemplateCapacity(ctx, spec.DiffTemplate, storage, locations)
		if e != nil {
			return nil, 0, "", e
		}
		if capacity < size {
			return nil, 0, "", fmt.Errorf("%w: disk: template smaller than base", ctl.ErrDiskCapacity)
		}
		size = capacity
		template = spec.DiffTemplate
		if ref.Kind == config.DiffTemplateRaw {
			path, e := artifact.ResolveDiskTemplate(ref.Ref, locations)
			if e != nil {
				return nil, 0, "", e
			}
			template = (manifest.Ref{Scheme: manifest.RefSchemeFile, Path: path}).String()
		}
	}
	if err = diffstore.ValidateWritableSize(size); err != nil {
		return nil, 0, "", fmt.Errorf("%w: %w", ctl.ErrDiskCapacity, err)
	}
	if spec.Size != nil && size != *spec.Size {
		return nil, 0, "", fmt.Errorf("%w: source capacity %d differs from requested size %d", ctl.ErrDiskCapacity, size, *spec.Size)
	}
	if len(streams) > 0 {
		base = diffstore.NewStreamReader(ctx, carrier.Layered(streams...), int64(streams[0].Size()))
	}
	return
}

// A retry may use a renamed file carrier without an identity selector. Read
// only its immutable layer identity. Provisioning templates are one-time inputs.
func diskRetryIdentity(ctx context.Context, spec config.DiskV1, storage *artifact.ProcessStorage, locations config.RefLocations) (string, error) {
	pin := func(raw string) (string, error) {
		ref, err := manifest.ParseBaseRef(raw)
		if err != nil {
			return "", err
		}
		if ref.Scheme != manifest.RefSchemeFile || ref.DigestScheme != "" {
			return raw, nil
		}
		stream, actual, err := openPureLayer(ctx, ref, storage, locations, true)
		if err != nil {
			return "", err
		}
		return actual.String(), stream.Close()
	}
	if spec.Base != "" {
		var err error
		if spec.Base, err = pin(spec.Base); err != nil {
			return "", err
		}
		spec.BaseFromRefs = slices.Clone(spec.BaseFromRefs)
		for i, raw := range spec.BaseFromRefs {
			if spec.BaseFromRefs[i], err = pin(raw); err != nil {
				return "", err
			}
		}
	}
	return spec.Identity(), nil
}

func openPureLayer(ctx context.Context, ref manifest.Ref, storage *artifact.ProcessStorage, locations config.RefLocations, pin bool) (fetch.Stream, manifest.Ref, error) {
	if ref.Scheme == manifest.RefSchemeLive {
		stream, scoped, err := storage.OpenLive(ctx, ref)
		if err == nil {
			role := stream.(interface{ Metadata() live.Metadata }).Metadata().Role
			if role != "image" && role != "overlay" {
				return nil, ref, errors.Join(errors.New("DiskV1 Live base must be a pure disk layer"), stream.Close())
			}
		}
		if err == nil && pin {
			var qualified string
			qualified, err = scoped.ScopeLiveRef(ref.String())
			if err == nil {
				ref, err = manifest.ParseRef(qualified)
			}
			if err != nil {
				stream.Close()
				return nil, ref, err
			}
		}
		return stream, ref, err
	}
	if ref.Scheme == manifest.RefSchemeManifest {
		stream, _, err := OpenManifestStream(ctx, ref.Path, storage.Fetcher())
		return stream, ref, err
	}
	path, err := locations.ResolveFile(ref, "")
	if err != nil {
		return nil, ref, err
	}
	file, err := storage.OpenFileWithLocations(ctx, path, ref, locations)
	if err != nil {
		return nil, ref, err
	}
	if pin && ref.DigestScheme == "" {
		ref, err = pureFileIdentity(ref, file)
		if err != nil {
			return nil, ref, errors.Join(err, file.Close())
		}
	}

	return file, ref, nil
}

// Inspect the selector chosen by this open, without interpreting any guest bytes.
func pureFileIdentity(ref manifest.Ref, stream fetch.Stream) (manifest.Ref, error) {
	if selected, ok := stream.(interface {
		RootManifestKey() (store.ContentKey, bool)
	}); ok {
		if key, bundle := selected.RootManifestKey(); bundle {
			ref.DigestScheme, ref.Digest = "manifest", manifest.HexKey(key)
			return ref, ref.Validate()
		}
	}
	if d, ok := stream.(tarstream.Digester); ok {
		ref.DigestScheme, ref.Digest = d.Digest()
	}
	if ref.DigestScheme == "" || ref.Digest == "" {
		return ref, errors.New("disk layer has no content identity")
	}
	return ref, ref.Validate()
}
