package sandbox

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/image"
	"github.com/kuasar-sandbox/accelerator/pkg/readerr"
	"github.com/kuasar-sandbox/sandboxer/internal/readretry"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
)

// ImageConfig captures the container default launch settings the
// flatten-ctl tool appends to the rootfs erofs as a trailing ZIP entry
// (config.json). When sandbox-ctl prepares the launch spec for sandbox-
// init, it merges these defaults with the sandbox.yaml `launch:` overrides.
//
// The fields mirror the OCI image config subset we honor.
type ImageConfig struct {
	Cmd        []string
	Entrypoint []string
	Env        []string // "K=V" form, OCI-native
	WorkingDir string
	User       string              // OCI User (uid:gid or name:group)
	StopSignal string              // OCI StopSignal (name or number)
	Volumes    map[string]struct{} // OCI Volumes; each → implicit empty mount
}

// MaterializeImageDefaults folds the persistent OCI image defaults into the
// portable workload fields of cfg.  A Sandbox artifact must remain runnable
// after a parent .sandbox used as a disk layer is published as Payload only;
// consequently C0 cannot depend on recursively reading that parent's
// config.json. EphemeralEnv is deliberately excluded from the fold and kept
// as invocation-only input.
//
// The resulting launch is idempotent when it is merged with the same image
// again: Exec is explicit, image environment keys are already present, and
// image Volumes have become explicit empty mounts.
func MaterializeImageDefaults(cfg *config.SandboxConfig, image *ImageConfig) error {
	if cfg == nil {
		return errors.New("materialize image defaults: nil Sandbox config")
	}
	persistent := cfg.Launch
	persistent.EphemeralEnv = nil
	spec, err := MergeLaunch(image, persistent)
	if err != nil {
		return err
	}
	eph := cfg.Launch.EphemeralEnv
	cfg.Launch.Exec = spec.Exec
	cfg.Launch.Args = append([]string(nil), spec.Args...)
	cfg.Launch.Env = cloneLaunchEnv(spec.Env)
	cfg.Launch.Workdir = spec.Workdir
	cfg.Launch.Restart = spec.Restart
	cfg.Launch.CgroupControl = spec.CgroupControl
	cfg.Launch.Placeholder = spec.Placeholder
	cfg.Launch.User = spec.User
	if spec.StopSignal != 0 {
		cfg.Launch.StopSignal = strconv.Itoa(spec.StopSignal)
	} else {
		cfg.Launch.StopSignal = ""
	}
	cfg.Launch.EphemeralEnv = eph

	mounts := effectiveMounts(cfg.Mounts, imageVolumes(image), cfg.Boot.Disks)
	cfg.Mounts = make([]config.MountConfig, len(mounts))
	for i := range mounts {
		cfg.Mounts[i] = config.MountConfig{
			Target: mounts[i].Target, Type: mounts[i].Type,
			Source: mounts[i].Source, Subpath: mounts[i].Subpath, Options: mounts[i].Options,
		}
	}
	return nil
}

func imageVolumes(image *ImageConfig) map[string]struct{} {
	if image == nil {
		return nil
	}
	return image.Volumes
}

func cloneLaunchEnv(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

// LoadImageConfig reads the trailing ZIP from the rootfs erofs at
// path and returns the parsed config. Convenience wrapper for the
// file:// disk URI path — distinguishes "file missing" (hard error)
// from "file present, no ZIP" (soft, empty config returned).
//
// manifest:// callers should use LoadImageConfigFrom directly with a
// fetch.Fetcher-backed io.ReaderAt — bytes don't need to round-trip
// through a temp file.
func LoadImageConfig(path string) (*ImageConfig, error) {
	if _, err := os.Stat(path); err != nil {
		return nil, fmt.Errorf("load image config: %w", err)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("load image config: %w", err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("load image config: %w", err)
	}
	return LoadImageConfigFrom(f, st.Size())
}

// LoadImageConfigFrom is the canonical reader: takes an io.ReaderAt
// of any source (regular file, fetch.Fetcher-backed manifest reader,
// in-memory buffer) and returns the parsed image config or an empty
// one when no trailer is present.
//
// Soft-failure semantics: missing ZIP trailer or missing config.json
// entry → empty config + nil error so callers can run MergeLaunch
// unconditionally. Hard errors (malformed JSON, transport failure)
// propagate.
//
// Delegates to image.ReadConfig, the authoritative reader paired
// with flatten-ctl's AppendConfigZip writer. We translate
// image.RuntimeConfig (persisted shape) into our internal
// ImageConfig (merge-step shape).
func LoadImageConfigFrom(r io.ReaderAt, size int64) (*ImageConfig, error) {
	if provider, ok := r.(interface{ ImageConfigBytes() []byte }); ok {
		if raw := provider.ImageConfigBytes(); raw != nil {
			return LoadImageConfigBytes(raw)
		}
	}
	// The ZIP library may accept all requested bytes despite a source error,
	// or translate a failed probe into an absent trailer. Preserve the cause
	// across this synchronous parse before accepting a result or soft miss.
	source := &imageConfigReader{ReaderAt: r}
	rc, err := image.ReadConfig(source, size)
	if source.err != nil {
		return nil, fmt.Errorf("load image config: %w", source.err)
	}
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return &ImageConfig{}, nil
		}
		return nil, fmt.Errorf("load image config: %w", err)
	}
	return imageConfigFromRuntime(rc), nil
}

type imageConfigReader struct {
	io.ReaderAt
	err error
}

func (r *imageConfigReader) ReadAt(buffer []byte, offset int64) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	n, err := r.ReaderAt.ReadAt(buffer, offset)
	if readretry.IsTerminal(err) || readerr.IsPermanent(err) {
		r.err = err
	}
	return n, err
}

// LoadImageConfigBytes decodes the exact config.json bytes retained by a
// strict flattened image or Sandbox reader.
func LoadImageConfigBytes(raw []byte) (*ImageConfig, error) {
	var rc image.RuntimeConfig
	if err := json.Unmarshal(raw, &rc); err != nil {
		return nil, fmt.Errorf("load image config: %w", err)
	}
	return imageConfigFromRuntime(&rc), nil
}

func imageConfigFromRuntime(rc *image.RuntimeConfig) *ImageConfig {
	return &ImageConfig{
		Cmd:        rc.Cmd,
		Entrypoint: rc.Entrypoint,
		Env:        rc.Env,
		WorkingDir: rc.WorkingDir,
		User:       rc.User,
		StopSignal: rc.StopSignal,
		Volumes:    rc.Volumes,
	}
}

// MergeLaunch combines image defaults with the sandbox.yaml launch
// override and returns the spec to send to sandbox-init.
//
// Precedence follows Docker's --entrypoint / args semantics:
//
//   - override.Exec set → replaces both ENTRYPOINT and CMD.
//     Resulting argv = [override.Exec] ++ override.Args.
//   - else image.Entrypoint non-empty → exec is image.Entrypoint[0].
//     If override.Args set, it replaces image.Cmd portion; otherwise
//     args = image.Entrypoint[1:] ++ image.Cmd.
//   - else image.Cmd non-empty → exec is image.Cmd[0]. If override.Args
//     set, it replaces image.Cmd[1:]; otherwise args = image.Cmd[1:].
//   - else → error (no executable resolvable).
//
// Env: image first, override on top (override keys win).
// Workdir / Restart: override else image else default.
func MergeLaunch(image *ImageConfig, override config.LaunchConfig) (*proto.LaunchSpec, error) {
	spec := &proto.LaunchSpec{
		Systemd:       override.EffectiveSystemd(),
		Workdir:       "/",
		Restart:       "never",
		CgroupControl: override.CgroupControl,
		LifecycleHook: override.LifecycleHook,
	}

	// Placeholder: no external program. Skip exec resolution (and any image
	// Entrypoint/Cmd); env/workdir/user still apply to the anchor process,
	// and Restart is forced to "always" at the end.
	switch {
	case override.Placeholder:
		spec.Placeholder = true

	case override.Exec != "":
		spec.Exec = override.Exec
		spec.Args = override.Args

	case image != nil && len(image.Entrypoint) > 0:
		spec.Exec = image.Entrypoint[0]
		entryRest := image.Entrypoint[1:]
		if len(override.Args) > 0 {
			spec.Args = append(append([]string{}, entryRest...), override.Args...)
		} else {
			spec.Args = append(append([]string{}, entryRest...), image.Cmd...)
		}

	case image != nil && len(image.Cmd) > 0:
		spec.Exec = image.Cmd[0]
		if len(override.Args) > 0 {
			spec.Args = override.Args
		} else {
			spec.Args = append([]string{}, image.Cmd[1:]...)
		}

	default:
		return nil, errMissingExec
	}

	// Env: image first, override on top.
	envMap := map[string]string{}
	if image != nil {
		for _, kv := range image.Env {
			if i := indexByte(kv, '='); i > 0 {
				envMap[kv[:i]] = kv[i+1:]
			}
		}
	}
	for k, v := range override.Env {
		envMap[k] = v
	}
	for k, v := range override.EphemeralEnv {
		envMap[k] = v
	}
	if len(envMap) > 0 {
		spec.Env = envMap
	}

	if override.Workdir != "" {
		spec.Workdir = override.Workdir
	} else if image != nil && image.WorkingDir != "" {
		spec.Workdir = image.WorkingDir
	}

	if override.Restart != "" {
		spec.Restart = override.Restart
	}
	if spec.Placeholder {
		// Forced regardless of any launch.restart: a placeholder is the
		// sandbox's anchor — killing it from an `exec` session must restart
		// it in place, never reboot the sandbox.
		spec.Restart = "always"
	}

	// User: override else image (named forms resolved guest-side).
	if override.User != "" {
		spec.User = override.User
	} else if image != nil {
		spec.User = image.User
	}

	// StopSignal: override else image; resolve name→number host-side.
	sigName := override.StopSignal
	if sigName == "" && image != nil {
		sigName = image.StopSignal
	}
	if sigName != "" {
		n, err := config.ParseStopSignal(sigName)
		if err != nil {
			return nil, fmt.Errorf("merge launch: stop_signal: %w", err)
		}
		spec.StopSignal = n
	}

	n, err := config.ParseRestoreSignal(override.RestoreSignal)
	if err != nil {
		return nil, fmt.Errorf("merge launch: restore_signal: %w", err)
	}
	spec.RestoreSignal = n
	return spec, nil
}

// effectiveMounts converts config mounts and merges image Volumes as
// implicit empty mounts (explicit config wins on the same target).
func effectiveMounts(mounts []config.MountConfig, volumes map[string]struct{}, disks []config.DiskConfig) []proto.MountSpec {
	out := make([]proto.MountSpec, 0, len(mounts)+len(volumes))
	ordinaryTargets := make(map[string]bool)
	slotTargets := make(map[string]bool)
	slots := make(map[string]bool)
	for _, disk := range disks {
		slots[disk.Name] = disk.Slot != nil
	}
	for _, m := range mounts {
		t := m.Type
		if t == "" {
			t = "empty"
		}
		out = append(out, proto.MountSpec{Target: m.Target, Type: t, Source: m.Source, Subpath: m.Subpath, Options: m.Options})
		if m.Type == "disk" && slots[m.Source] {
			slotTargets[slotVolumeTarget(m.Target)] = true
		} else {
			ordinaryTargets[path.Clean(m.Target)] = true
		}
	}
	// Deterministic order for image Volumes.
	vols := make([]string, 0, len(volumes))
	for v := range volumes {
		if ordinaryTargets[path.Clean(v)] || slotTargets[slotVolumeTarget(v)] {
			continue
		}
		vols = append(vols, v)
	}
	sort.Strings(vols)
	for _, v := range vols {
		out = append(out, proto.MountSpec{Target: v, Type: "empty"})
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// A parent component in a saved mount or image VOLUME can traverse an image
// symlink. For slots only the Guest can resolve it; exact spellings still match.
func slotVolumeTarget(target string) string {
	if strings.Contains("/"+target+"/", "/../") {
		return target
	}
	return path.Clean(target)
}

// toProtoInit converts config init slices to proto slices.
func toProtoInit(init []config.InitConfig) []proto.InitSpec {
	if len(init) == 0 {
		return nil
	}
	out := make([]proto.InitSpec, len(init))
	for i, it := range init {
		out[i] = proto.InitSpec{
			Exec:      it.Exec,
			Args:      it.Args,
			Env:       it.Env,
			Workdir:   it.Workdir,
			User:      it.User,
			TimeoutMs: durationMs(it.Timeout),
		}
	}
	return out
}

// toProtoPlugins converts config plugin slices to proto slices.
func toProtoPlugins(plugins []config.PluginConfig) ([]proto.PluginSpec, error) {
	if len(plugins) == 0 {
		return nil, nil
	}
	out := make([]proto.PluginSpec, len(plugins))
	for i, p := range plugins {
		sig, err := config.ParseRestoreSignal(p.RestoreSignal)
		if err != nil {
			return nil, fmt.Errorf("launch.plugin[%d].restore_signal: %w", i, err)
		}
		out[i] = proto.PluginSpec{
			Exec:          p.Exec,
			Args:          p.Args,
			Env:           p.Env,
			Workdir:       p.Workdir,
			User:          p.User,
			Restart:       p.Restart,
			RestoreSignal: sig,
			LifecycleHook: p.LifecycleHook,
		}
	}
	return out, nil
}

// durationMs parses a Go duration (already config-validated) to milliseconds;
// "" / parse error → 0 (no timeout).
func durationMs(s string) int64 {
	if s == "" {
		return 0
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0
	}
	return d.Milliseconds()
}

var errMissingExec = errMessage("merge launch: no executable found — set sandbox.yaml launch.exec, or ensure the rootfs image's config.json has Entrypoint/Cmd")

type errMessage string

func (e errMessage) Error() string { return string(e) }

// indexByte is a small helper to avoid importing strings into this file.
func indexByte(s string, c byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == c {
			return i
		}
	}
	return -1
}
