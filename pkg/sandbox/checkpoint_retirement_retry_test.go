package sandbox

import (
	"context"
	"errors"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"os"
	"syscall"
	"testing"
	"time"
)

func TestRetirementPublicationRetriesOnlyMetadata(t *testing.T) {
	attempts := 0
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := retryRetirementPublication(ctx, func() error {
		attempts++
		if attempts == 1 {
			return &os.PathError{Op: "write", Path: "capture", Err: syscall.ENOSPC}
		}
		return nil
	})
	if err != nil || attempts != 2 {
		t.Fatalf("publication %d %v", attempts, err)
	}
}
func TestRetirementPublicationDoesNotRetryConflictingIdentity(t *testing.T) {
	attempts := 0
	err := retryRetirementPublication(context.Background(), func() error { attempts++; return holder.ErrConflict })
	if !errors.Is(err, holder.ErrConflict) || attempts != 1 {
		t.Fatalf("conflict %d %v", attempts, err)
	}
}
