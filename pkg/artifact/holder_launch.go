package artifact

import (
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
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

// ValidateHolderStorage checks that a child can reconstruct the effective local
// policy and codec. Call before freezing memory or handing over connected FDs.
// An arbitrary in-process codec cannot be transferred to an executable.
func (s *ProcessStorage) ValidateHolderStorage() error {
	_, err := s.holderStorageConfig()
	return err
}

func (s *ProcessStorage) holderStorageConfig() (config.ManifestConfig, error) {
	var cfg config.ManifestConfig
	if s == nil {
		return cfg, nil
	}
	if s.cfg != nil {
		cfg = *s.cfg
	}
	// The SDK's explicit local access overrides the manifest policy, in both
	// directions. Never silently substitute a different codec or customer key.
	cfg.Crypto.Local = manifestcrypto.LocalOff
	var codec *manifestcrypto.TarStreamCodec
	if s.localCodec != nil {
		var ok bool
		codec, ok = s.localCodec.(*manifestcrypto.TarStreamCodec)
		if !ok || codec == nil {
			return config.ManifestConfig{}, fmt.Errorf("holder: local codec cannot be reconstructed by the child")
		}
		cfg.Crypto.Local = manifestcrypto.LocalAuto
		if s.localRequired {
			cfg.Crypto.Local = manifestcrypto.LocalRequired
		}
	} else if s.localRequired {
		return config.ManifestConfig{}, fmt.Errorf("holder: required local encryption needs a codec")
	}
	// Plaintext memory-only storage needs no customer key. Live and Bundle
	// callers validate theirs separately; an encrypted writer always needs it.
	if s.keyFn == nil {
		if codec != nil {
			return config.ManifestConfig{}, fmt.Errorf("holder: local codec requires a customer key")
		}
		return cfg, nil
	}
	key, err := s.keyFn()
	if err != nil {
		if codec != nil {
			return config.ManifestConfig{}, fmt.Errorf("holder customer key: %w", err)
		}
		return cfg, nil
	}
	defer clear(key[:])
	if codec != nil {
		expected, err := manifestcrypto.NewTarStreamCodec(key)
		if err != nil {
			return config.ManifestConfig{}, err
		}
		if codec.KeyedDigest([32]byte{}) != expected.KeyedDigest([32]byte{}) {
			return config.ManifestConfig{}, fmt.Errorf("holder: local codec does not match the customer key")
		}
	}
	cfg.Manifest.Key = hex.EncodeToString(key[:])
	return cfg, nil
}

// StartHolder passes immutable storage configuration through an inherited
// anonymous file, keeping resolved keys out of argv, logs and the filesystem.
// The caller retains original input FDs; only the child inherits its copies.
func (s *ProcessStorage) StartHolder(executable string, args []string, files []*os.File, stderr io.Writer) (*holder.Process, error) {
	cfg, err := s.holderStorageConfig()
	if err != nil {
		return nil, err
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
