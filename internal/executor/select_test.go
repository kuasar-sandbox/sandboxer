package executor

import (
	"errors"
	"fmt"
	"os"
	"syscall"
	"testing"
)

func TestSelection(t *testing.T) {
	for _, s := range []string{"", KVM, GVisor, Auto, "invalid"} {
		for _, bound := range []string{KVM, GVisor} {
			got, err := Restore(s, bound)
			valid := s == Auto || s == bound || s == "" && bound == KVM
			if valid != (err == nil) || valid && got != bound {
				t.Errorf("restore(%q,%q)=%q,%v", s, bound, got, err)
			}
		}
		for _, tc := range []struct {
			err  error
			want string
		}{{nil, KVM}, {syscall.ENOENT, GVisor}, {syscall.EACCES, GVisor}, {syscall.ENODEV, GVisor}, {syscall.EPERM, GVisor}, {errUnsupportedAPI, GVisor}, {syscall.EMFILE, ""}, {syscall.ENOMEM, ""}, {syscall.EIO, ""}} {
			probes := 0
			got, err := cold(s, func() error {
				probes++
				if tc.err != nil {
					return fmt.Errorf("wrapped: %w", tc.err)
				}
				return nil
			})
			want := map[string]string{"": KVM, KVM: KVM, GVisor: GVisor, Auto: tc.want}[s]
			if got != want || (want == "") != (err != nil) || (s == Auto) != (probes == 1) || s == Auto && err != nil && !errors.Is(err, tc.err) {
				t.Fatalf("cold(%q,%v)=%q,%v probes=%d", s, tc.err, got, err, probes)
			}
		}
	}
}

func TestHostProbe(t *testing.T) {
	selected, err := Cold(Auto)
	if want := os.Getenv("KUASAR_TEST_EXPECT_EXECUTOR"); want != "" {
		if err != nil || selected != want {
			t.Fatalf("auto=%s probe=%v want=%s", selected, err, want)
		}
	}
	if err == nil && selected != KVM && selected != GVisor || err != nil && selected != "" {
		t.Fatalf("invalid selection %q with probe error %v", selected, err)
	}
	t.Logf("auto=%s probe=%v", selected, err)
}
