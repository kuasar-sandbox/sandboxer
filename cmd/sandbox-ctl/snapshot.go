package main

import (
	"fmt"
	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
)

func snapshotCmd(args []string) int { return captureCommand("snapshot", args) }

func snapshotDropCachesWarning(dropCaches bool, result proto.DropCachesResult) string {
	switch {
	case !dropCaches && result == proto.DropCachesUnknown:
		return "guest did not report drop_caches capability; it may have dropped caches despite --drop-caches=false"
	case !dropCaches && result != proto.DropCachesSkipped:
		return fmt.Sprintf("guest reported drop_caches=%s despite --drop-caches=false", result)
	case dropCaches && result == proto.DropCachesFailed:
		return "guest failed to write drop_caches; snapshot continued because cache dropping is best-effort"
	case dropCaches && result == proto.DropCachesSkipped:
		return "guest unexpectedly skipped drop_caches although the snapshot requested it"
	default:
		return ""
	}
}
