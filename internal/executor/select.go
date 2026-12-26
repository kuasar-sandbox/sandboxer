// Package executor resolves the isolation model before acquiring runtime resources.
package executor

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

const (
	Auto   = "auto"
	KVM    = "kvm"
	GVisor = "gvisor"
)

// The SDK zero value predates executor selection and requires hardware isolation.
// Command callers pass Auto explicitly.
func request(s string) (string, error) {
	switch s {
	case "":
		return KVM, nil
	case Auto, KVM, GVisor:
		return s, nil
	default:
		return "", fmt.Errorf("invalid executor %q (want auto, kvm or gvisor)", s)
	}
}

func Cold(s string) (string, error) { return cold(s, probeKVM) }

func cold(s string, probe func() error) (string, error) {
	requested, err := request(s)
	if err != nil || requested != Auto {
		return requested, err
	}
	err = probe()
	if err == nil {
		return KVM, nil
	}
	for _, cause := range []error{syscall.ENOENT, syscall.ENODEV, syscall.EACCES, syscall.EPERM, syscall.ENOTTY, syscall.EOPNOTSUPP, syscall.ENOSYS, errUnsupportedAPI} {
		if errors.Is(err, cause) {
			return GVisor, nil
		}
	}
	return "", fmt.Errorf("probe KVM: %w", err)
}

func Restore(s, bound string) (string, error) {
	requested, err := request(s)
	if err != nil {
		return "", err
	}
	if bound != KVM && bound != GVisor {
		return "", fmt.Errorf("unsupported snapshot executor %q", bound)
	}
	if requested != Auto && requested != bound {
		return "", fmt.Errorf("executor mismatch: requested=%s snapshot=%s", requested, bound)
	}
	return bound, nil
}

var errUnsupportedAPI = errors.New("unsupported KVM API version")

func probeKVM() error {
	f, err := os.OpenFile("/dev/kvm", os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	const getAPIVersion, createVM = 0xae00, 0xae01
	version, _, errno := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), getAPIVersion, 0)
	if errno != 0 {
		return fmt.Errorf("KVM_GET_API_VERSION: %w", errno)
	}
	if version != 12 {
		return fmt.Errorf("%w: %d", errUnsupportedAPI, version)
	}
	vm, _, errno := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), createVM, 0)
	if errno != 0 {
		return fmt.Errorf("KVM_CREATE_VM: %w", errno)
	}
	return syscall.Close(int(vm))
}
