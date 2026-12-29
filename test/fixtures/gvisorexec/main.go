// gvisorexec wraps prebuilt test block images into a local E, and verifies
// the public S descriptor returned by a named memory checkpoint. It never
// mounts, extracts or interprets guest filesystem contents.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/restore"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandbox"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

// Restrict the fixture packer to a single sequential pass over each input.
// A superblock probe or a second pass fails the test.
type stream struct {
	f          *os.File
	next, size int64
}

func (s *stream) ReadAt(p []byte, off int64) (int, error) {
	if off != s.next || len(p) < 4096 && off+int64(len(p)) != s.size {
		return 0, fmt.Errorf("non-streaming fixture read at %d len %d (next %d)", off, len(p), s.next)
	}
	n, err := s.f.ReadAt(p, off)
	s.next += int64(n)
	return n, err
}

func wrap(path string, fn func(sparse.Source) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return fmt.Errorf("empty or non-regular block fixture %q", path)
	}
	r := &stream{f: f, size: info.Size()}
	source, err := sparse.NewSource(r, uint64(r.size), nil)
	if err != nil {
		return err
	}
	if err := fn(source); err != nil {
		return err
	}
	if r.next != r.size {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func publish(dir, role string, source sparse.Source) (string, error) {
	f, err := os.CreateTemp(dir, "pack-")
	if err != nil {
		return "", err
	}
	defer os.Remove(f.Name())
	scheme, id, err := tarstream.WriteTo(context.Background(), f, role, source)
	if err = errors.Join(err, f.Close()); err != nil {
		return "", err
	}
	if scheme != tarstream.DigestScheme {
		return "", fmt.Errorf("unexpected fixture scheme %q", scheme)
	}
	name := id + "." + role
	if err := os.Link(f.Name(), filepath.Join(dir, name)); err != nil {
		return "", err
	}
	return "file://" + name + "@" + scheme + ":" + id, nil
}

// The shell's token and PID must survive both restores. A separate hook runs
// as a subscribed plugin. The harness streams its binary through exec stdin
// after cold boot, keeping it out of the host's block-device preparation.
const primary = `set -eu
b=/bin/busybox
token=$($b od -An -N16 -tx1 /dev/urandom | $b tr -d ' \n')
test "${#token}" = 32
trap 'echo restore $$ "$token" >>/work/epochs' USR1
trap 'exit 0' TERM
echo cold $$ "$token" >>/work/epochs
while ! test -f /run/lifecycle-probe/stop; do $b sleep 1; done
$b sleep 0.25`

const plugin = `set -eu
while ! test -x /run/lifecycle-probe/probe; do /bin/busybox sleep 0.1; done
exec /run/lifecycle-probe/probe`

func pack(dir, lower, upper, kernel, runtime, systemd string) error {
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	host := &config.SandboxConfig{}
	host.Boot.Kernel, host.Boot.Runtime = "file://"+kernel, "file://"+runtime
	identity, err := sandbox.ResolvePortableProjection(host)
	if err != nil {
		return err
	}
	direct := os.Getenv("GVISOR_TEST_EXT4_ROOT") == "1"
	var image string
	if !direct || os.Getenv("GVISOR_TEST_DISKS") == "1" {
		err = wrap(lower, func(src sparse.Source) error {
			var err error
			image, err = publish(dir, "image", src)
			return err
		})
		if err != nil {
			return err
		}
	}
	cfg := &config.PortableSandboxConfig{
		Version: config.PortableSandboxConfigVersion,
		Resources: config.PortableResourcesConfig{
			Capacity:    config.CapacityConfig{CPU: 1, Memory: "512MiB"},
			Allocatable: config.AllocatableConfig{CPU: 1, Memory: "256MiB"},
		},
		Boot: config.PortableBootConfig{
			Kernel: identity.KernelRef, Runtime: identity.RuntimeRef,
			Root: config.PortableRootConfig{Base: image, Overlay: &config.PortableOverlayConfig{Base: "self"}},
		},
		Init: []config.InitConfig{{Exec: "/bin/busybox", Args: []string{"sh", "-ec", "/bin/busybox mkdir -p /work /run/lifecycle-probe"}}},
		Launch: config.PortableLaunchConfig{
			Systemd: systemd, PIDNamespace: "shared", Exec: "/bin/busybox", Args: []string{"sh", "-c", primary},
			Workdir: "/", Restart: "never", RestoreSignal: "SIGUSR1",
			Plugin: []config.PortablePluginConfig{{Exec: "/bin/busybox", Args: []string{"sh", "-c", plugin}, Restart: "never", LifecycleHook: true}},
		},
	}
	if direct {
		cfg.Boot.Root = config.PortableRootConfig{Base: "self"}
	}
	if os.Getenv("GVISOR_TEST_NETWORK") == "1" {
		cfg.Network = config.PortableNetworkConfig{Enabled: true, Interface: "eth0"}
		cfg.Launch.Plugin[0].Args[2] += " network"
		switch os.Getenv("GVISOR_TEST_RECONFIGURE") {
		case "wildcard":
			cfg.Launch.Plugin[0].Args[2] += " wildcard"
		case "udp":
			cfg.Launch.Plugin[0].Args[2] += " wildcard bound-udp"
		}
	}
	if os.Getenv("GVISOR_TEST_DISKS") == "1" {
		cfg.Launch.Plugin[0].Args[2] += " disks"
		// A cold YAML (not E) exercises creation of new mkfs writers. Use
		// the same EROFS lower for every overlay, but independent writers.
		lowerRef := "file://" + dir + "/" + strings.TrimPrefix(image, "file://")
		root := config.RootConfig{Base: lowerRef, Overlay: &config.OverlayConfig{DiffTemplate: "mkfs://ext4?size=64MiB"}}
		var disks []config.DiskConfig
		var mounts []config.MountConfig
		for i := 0; i < config.MaxDataDisks; i++ {
			name := fmt.Sprintf("d%d", i)
			d := config.DiskConfig{Name: name}
			if i%2 == 0 {
				d.DiffTemplate = "mkfs://ext4?size=32MiB"
			} else {
				d.RootConfig = root
			}
			disks = append(disks, d)
			m := config.MountConfig{Type: "disk", Source: name, Target: "/" + name}
			if i < 2 {
				m.Subpath = "one"
			}
			mounts = append(mounts, m)
			if i < 2 {
				m.Subpath = "two"
				m.Target += "-two"
				mounts = append(mounts, m)
			}
		}
		mounts = append(mounts, config.MountConfig{Type: "tmpfs", Target: "/scratch"}, config.MountConfig{Type: "empty", Target: "/empty"})
		if direct {
			// A cold disk base must be an artifact, not a local raw image.
			if err := wrap(upper, func(src sparse.Source) error {
				ref, err := publish(dir, "image", src)
				if err != nil {
					return err
				}
				root = config.RootConfig{Base: "file://" + dir + "/" + strings.TrimPrefix(ref, "file://")}
				return nil
			}); err != nil {
				return err
			}
		}
		data, err := yaml.Marshal(map[string]any{
			"boot":   map[string]any{"root": root, "disks": disks},
			"mounts": mounts, "init": cfg.Init, "launch": cfg.Launch,
		})
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "disks.yaml"), data, 0600); err != nil {
			return err
		}
	}
	raw, err := config.MarshalPortableSandboxConfig(cfg)
	if err != nil {
		return err
	}
	return wrap(upper, func(src sparse.Source) error {
		e, err := sandboxfile.BuildSourceContext(context.Background(), src, nil, raw)
		if err != nil {
			return err
		}
		ref, err := publish(dir, "sandbox", e)
		if err != nil {
			return err
		}
		name, _, _ := strings.Cut(strings.TrimPrefix(ref, "file://"), "@")
		fmt.Println(filepath.Join(dir, name))
		return nil
	})
}

func check(dir, id, receipt string) error {
	data, err := os.ReadFile(receipt)
	if err != nil {
		return err
	}
	var result struct {
		ID  string `json:"checkpointId"`
		Ref string `json:"snapshotRef"`
	}
	if err := json.Unmarshal(data, &result); err != nil {
		return err
	}
	ref, err := manifest.ParseRef(result.Ref)
	if err != nil {
		return err
	}
	if result.ID != id || ref.Scheme != manifest.RefSchemeFile || ref.Path != filepath.Base(ref.Path) || ref.Path == "." || ref.Path == ".." || ref.Digest == "" {
		return fmt.Errorf("unexpected checkpoint receipt %+v", result)
	}
	reader, err := restore.NewSnapshotCfgReader(nil)
	if err != nil {
		return err
	}
	defer reader.Close()
	raw, err := reader.ReadRaw(context.Background(), result.Ref, restore.SnapshotCfgReadOptions{RelativeDir: dir})
	if err != nil {
		return err
	}
	cfg, err := snapshot.ParseConfig(raw)
	if err != nil {
		return err
	}
	if cfg.Version != 1 || cfg.Executor != snapshot.ExecutorGVisor {
		return fmt.Errorf("expected an explicit V1 gvisor snapshot, got version=%d executor=%q", cfg.Version, cfg.Executor)
	}
	fmt.Println(filepath.Join(dir, ref.Path))
	return nil
}

func main() {
	args := os.Args[1:]
	var err error
	switch {
	case len(args) == 7 && args[0] == "pack":
		err = pack(args[1], args[2], args[3], args[4], args[5], args[6])
	case len(args) == 4 && args[0] == "check":
		err = check(args[1], args[2], args[3])
	default:
		err = errors.New("usage: gvisorexec pack DIR LOWER UPPER KERNEL RUNTIME SYSTEMD | check DIR CHECKPOINT RECEIPT")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
