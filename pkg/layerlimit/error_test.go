package layerlimit

import (
	"errors"
	"fmt"
	"testing"
)

func TestExitStatus(t *testing.T) {
	if ExitStatus(fmt.Errorf("wrapped: %w", ErrExceeded)) != ExitCode {
		t.Fatal("lost category")
	}
	if ExitStatus(errors.New(ErrExceeded.Error())) != 1 {
		t.Fatal("matched message")
	}
}
