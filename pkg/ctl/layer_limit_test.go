package ctl

import (
	"errors"
	"fmt"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/layerlimit"
)

func TestLayerLimitWireContract(t *testing.T) {
	for _, rejected := range []bool{false, true} {
		err := fmt.Errorf("private artifact: %w", layerlimit.ErrExceeded)
		if rejected {
			err = errors.Join(ErrCaptureRejected, err)
		}
		code := captureErrorCode(err)
		want := layerlimit.Code
		if rejected {
			want = layerlimit.RejectedCode
		}
		if code != want {
			t.Fatalf("code=%s", code)
		}
		decoded := CaptureError(Response{Type: TypeError, Code: code, Msg: "private diagnostic"})
		if !errors.Is(decoded, layerlimit.ErrExceeded) || errors.Is(decoded, ErrCaptureRejected) != rejected {
			t.Fatalf("decoded=%v", decoded)
		}
	}
	for _, msg := range []string{layerlimit.Code, layerlimit.ErrExceeded.Error(), "snapshot from_refs exceeds 64 entries"} {
		if errors.Is(CaptureError(Response{Type: TypeError, Msg: msg}), layerlimit.ErrExceeded) || captureErrorCode(errors.New(msg)) != "" {
			t.Fatal("classified diagnostic text")
		}
	}
}
