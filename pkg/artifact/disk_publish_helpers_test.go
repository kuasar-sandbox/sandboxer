package artifact

import "context"

// Value helper keeps payload-read assertions concise; every call exercises the
// public frozen publication entry point.
func (s *ProcessStorage) publishTestDisk(ctx context.Context, req diskPublishInput) (DiskV1, error) {
	result, err := s.publishTestDiskReport(ctx, req)
	return result.Disk, err
}
func (s *ProcessStorage) publishTestDiskReport(ctx context.Context, req diskPublishInput) (DiskExportResult, error) {
	return s.PublishDisk(ctx, PublishDiskRequest{Source: FrozenPublishSource{Reference: req.SourceRef, Directory: req.SourceDir, DiskName: req.DiskName, Disk: req.disk}, Target: req.Target, RefLocations: req.RefLocations})
}
