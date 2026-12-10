// Package layerlimit defines the portable checkpoint reference-limit contract.
package layerlimit

import "errors"

const Code = "checkpoint_layer_limit_exceeded"

// RejectedCode additionally proves that capture was rejected before commit.
const RejectedCode = "checkpoint_layer_limit_exceeded_before_commit"
const ExitCode = 80
const RejectedExitCode = 81

var ErrExceeded = errors.New("checkpoint layer limit exceeded")

// ExitStatus preserves the error category across a CLI process boundary.
func ExitStatus(err error) int {
	if errors.Is(err, ErrExceeded) {
		return ExitCode
	}
	return 1
}
