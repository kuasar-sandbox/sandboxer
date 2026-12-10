package artifact

import (
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"golang.org/x/sys/unix"
	"gopkg.in/yaml.v3"
)

// HolderExecutable resolves an explicitly supplied binary, the current CLI,
// or the installed sandbox-ctl for embedded SDK users. Resolve before capture.
func HolderExecutable(explicit string) (string, error) {
	if explicit != "" {
		return exec.LookPath(explicit)
	}
	self, err := os.Executable()
	if err == nil && filepath.Base(self) == "sandbox-ctl" {
		return self, nil
	}
	return exec.LookPath("sandbox-ctl")
}

// StartHolder passes immutable storage configuration through an inherited
// anonymous file, keeping resolved keys out of argv, logs and the filesystem.
// The caller retains original input FDs; only the child inherits its copies.
func (s *ProcessStorage) StartHolder(executable string, args []string, files []*os.File, stderr io.Writer) (*holder.Process, error) {
	var cfg config.ManifestConfig
	if s.cfg != nil {
		cfg = *s.cfg
	}
	// A memory-only plaintext holder does not require a customer key. Live
	// and encrypted/bundle writers already validate one before this call.
	if s.keyFn != nil {
		key, err := s.keyFn()
		if err == nil {
			cfg.Manifest.Key = hex.EncodeToString(key[:])
			clear(key[:])
		} else if s.LocalRequired() {
			return nil, err
		}
	}
	data, err := yaml.Marshal(&cfg)
	if err != nil {
		return nil, err
	}
	defer clear(data)
	fd, err := unix.MemfdCreate("holder-storage-config", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), "holder-storage-config")
	defer file.Close()
	if _, err = file.Write(data); err != nil {
		return nil, err
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	if _, err = unix.FcntlInt(file.Fd(), unix.F_ADD_SEALS, unix.F_SEAL_WRITE|unix.F_SEAL_GROW|unix.F_SEAL_SHRINK|unix.F_SEAL_SEAL); err != nil {
		return nil, err
	}
	args = append(append([]string(nil), args...), "--manifest-config", fmt.Sprintf("/proc/self/fd/%d", 3+len(files)))
	var env []string
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "MANIFEST_KEY=") {
			env = append(env, entry)
		}
	}
	return holder.Start(holder.Launch{Executable: executable, Args: args, Files: append(append([]*os.File(nil), files...), file), Env: env, Stderr: stderr})
}
