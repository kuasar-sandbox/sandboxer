package artifact

import (
	"context"
	"errors"
	"path/filepath"
	"strings"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
)

// FrozenPublishSource describes existing immutable content. It cannot select
// a Runtime, capture live state, create a disk, or delete a checkpoint.
type FrozenPublishSource struct {
	Reference string
	Directory string
	DiskName  string
	Disk      *DiskV1
}

type PublicationTargetKind string

const (
	PublicationStore     PublicationTargetKind = "store"
	PublicationDirectory PublicationTargetKind = "directory"
	PublicationLive      PublicationTargetKind = "live"
)

// PublicationTarget explicitly separates target kind from location naming.
// An empty Location is an anonymous directory, never an implicit Store.
type PublicationTarget struct {
	Kind      PublicationTargetKind
	Directory string
	Location  string
}

type PublishDiskRequest struct {
	// Mode selects newly generated directory layers; existing carriers are inherited.
	Mode         string
	Source       FrozenPublishSource
	Target       PublicationTarget
	RefLocations config.RefLocations
}

func (s *ProcessStorage) PublishDisk(ctx context.Context, req PublishDiskRequest) (DiskExportResult, error) {
	if req.Target.Kind == PublicationLive {
		return DiskExportResult{}, errors.New("Live disk publication requires a retained Publisher.PlanLive result")
	}
	input := req.Source
	if (input.Reference != "") == (input.Disk != nil) {
		return DiskExportResult{}, errors.New("publish disk: select one frozen source")
	}
	if input.Directory != "" && !filepath.IsAbs(input.Directory) {
		return DiskExportResult{}, errors.New("publish disk: source directory must be absolute")
	}
	internal := diskPublishInput{Mode: req.Mode, SourceRef: input.Reference, SourceDir: input.Directory, DiskName: input.DiskName, RefLocations: req.RefLocations, disk: input.Disk, Target: req.Target}
	if strings.HasSuffix(input.Reference, ".disk-checkpoint") {
		if input.DiskName != "" {
			return DiskExportResult{}, errors.New("disk checkpoint already selects its disk")
		}
		path := input.Reference
		if !filepath.IsAbs(path) {
			if input.Directory == "" {
				return DiskExportResult{}, errors.New("disk checkpoint requires source directory")
			}
			path = filepath.Join(input.Directory, path)
		}
		internal.checkpointPath = path
	}
	return s.publishDiskWithReport(ctx, internal)
}

// PublishFrozen publishes an E/S graph with an explicit source directory.
// Disk publication has its own result type and uses ProcessStorage.PublishDisk.
func (p *Publisher) PublishFrozen(ctx context.Context, source FrozenPublishSource, options RewriteOptions) (PublishResult, error) {
	if source.Disk != nil || source.DiskName != "" || source.Reference == "" {
		return PublishResult{}, errors.New("publish: E/S source required")
	}
	if source.Directory != "" && !filepath.IsAbs(source.Directory) {
		return PublishResult{}, errors.New("publish: source directory must be absolute")
	}
	op := *p
	op.sourceDirectory = source.Directory
	if strings.HasPrefix(source.Reference, "live://") && source.Directory != "" {
		access, closer, err := p.storage.OpenCheckpointLiveAccess(ctx, source.Directory)
		if err != nil {
			return PublishResult{}, err
		}
		op.storage = access
		if closer != nil {
			if p.live != nil {
				p.live.retain(closer.Close)
			} else {
				result, err := op.PublishWithOptions(ctx, source.Reference, options)
				return result, errors.Join(err, closer.Close())
			}
		}
	}
	return op.PublishWithOptions(ctx, source.Reference, options)
}

// NewPublisher selects the target explicitly, independently of its name.
func NewPublisher(storage *ProcessStorage, target PublicationTarget, locations config.RefLocations, logf func(string, ...any)) (*Publisher, error) {
	if storage == nil {
		return nil, errors.New("publish requires storage")
	}
	if err := target.validate(); err != nil {
		return nil, err
	}
	switch target.Kind {
	case PublicationStore:
		if target.Directory != "" || target.Location != "" {
			return nil, errors.New("Store target does not accept a directory or location")
		}
		return NewManifestPublisher(storage, storage.ManifestConfig(), locations, logf)
	case PublicationDirectory:
		return newDirectoryPublisher(storage, target.Location, target.Directory, locations, logf)
	case PublicationLive:
		return newPublisher(storage, locations, newLivePublishTarget(), logf), nil
	default:
		return nil, errors.New("publication requires an explicit target kind")
	}
}

// PublishSandboxGraph publishes assembled E directly from its stable source.
func (p *Publisher) PublishSandboxGraph(ctx context.Context, source sparse.Source, directory string, localPaths ...map[string]string) (PublishResult, error) {
	root, err := sandboxfile.Open(ctx, borrowSource(source))
	if err != nil {
		return PublishResult{}, err
	}
	defer root.Close()
	op := p.operation()
	if len(localPaths) > 1 {
		return PublishResult{}, errors.New("one source binding map is required")
	}
	if len(localPaths) == 1 {
		op.sourcePaths = localPaths[0]
		for raw, path := range op.sourcePaths {
			ref, e := manifest.ParseRef(raw)
			if e != nil || ref.Scheme != manifest.RefSchemeFile || ref.Location != "" || !filepath.IsAbs(path) {
				return PublishResult{}, errors.New("invalid local graph source binding")
			}
		}
	}
	scope := publishScope{format: carrier.Of(source).Format, relativeDir: directory, fetcher: p.storage.Fetcher()}
	ref, err := op.publishSandboxRoot(ctx, "", scope, root)
	if err != nil {
		return PublishResult{}, err
	}
	return op.result(RoleSandbox, ref, "")
}

func (t PublicationTarget) validate() error {
	switch t.Kind {
	case PublicationStore:
		if t.Directory != "" || t.Location != "" {
			return errors.New("Store target does not accept a directory or location")
		}
	case PublicationDirectory:
		if !filepath.IsAbs(t.Directory) {
			return errors.New("publication directory must be absolute")
		}
		if err := (manifest.Ref{Scheme: manifest.RefSchemeFile, Path: "probe.bundle", Location: t.Location}).Validate(); err != nil {
			return err
		}
	case PublicationLive:
		if t.Directory != "" || t.Location != "" {
			return errors.New("Live target does not accept an output directory or location")
		}
	default:
		return errors.New("publication target kind must be store, directory or live")
	}
	return nil
}
