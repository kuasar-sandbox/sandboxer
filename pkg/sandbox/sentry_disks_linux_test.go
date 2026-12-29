package sandbox

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/internal/diskpolicy"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/internal/gvisorstate"
)

func TestSentryDirectRootPreflight(t *testing.T) {
	ctx := diskpolicy.WithOpaque(t.Context())
	cfg := &config.SandboxConfig{}
	cfg.Launch.Exec = "/app"
	dir := t.TempDir()
	preflight := func() error {
		_, err := preflightColdArtifacts(ctx, cfg, nil, nil, dir, "demo", nil, [32]byte{}, false, nil, nil)
		return err
	}
	if err := preflight(); err == nil {
		t.Fatal("missing source accepted")
	}
	cfg.Boot.Root.DiffTemplate = "mkfs://ext4?size=1MiB"
	if err := preflight(); !errors.Is(err, errSentryEmptyRoot) {
		t.Fatalf("fresh blank root: %v", err)
	}
	// An existing private writer takes precedence over an unused generator.
	// No filesystem bytes should be interpreted by the host.
	path := filepath.Join(dir, "populated.diff")
	disk, err := diffstore.OpenDisk(path, nil, diffstore.DiffInit{CreateSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if err = disk.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Boot.Root.Diff = "file://" + path
	if err = preflight(); err != nil {
		t.Fatal(err)
	}
	cfg.Boot.Disks = []config.DiskConfig{{Name: "slot", Slot: &config.DiskSlotConfig{}}}
	if err = preflight(); err == nil {
		t.Fatal("slot accepted with ext4 root")
	}
}

func TestSentryRootBackendMismatch(t *testing.T) {
	cfg := &config.SandboxConfig{}
	cfg.Boot.Root.Base = "file:///root.ext4"
	var s sentryDisks
	for _, d := range []DiskBackend{
		{Overlay: true, Cow: &diffstore.Disk{}},
		{Slot: true, Cow: &diffstore.Disk{}},
		{Reader: &diffstore.Disk{}, Cow: &diffstore.Disk{}},
		{},
	} {
		if err := s.open(t.Context(), []DiskBackend{d}, cfg, nil); err == nil {
			t.Fatal("invalid backend accepted")
		}
	}
	cfg.Boot.Root.Overlay = &config.OverlayConfig{}
	if err := s.open(t.Context(), []DiskBackend{{Cow: &diffstore.Disk{}}}, cfg, nil); err == nil {
		t.Fatal("missing lower changed root shape")
	}
}

func TestSentryDiskArguments(t *testing.T) {
	dir := t.TempDir()
	file := func() *os.File {
		f, err := os.CreateTemp(dir, "image")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		return f
	}
	lower, upper, a, b, c := file(), file(), file(), file(), file()
	state, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	direct := sentryDisk{upper: upper}
	overlay := sentryDisk{overlay: true, lower: lower, upper: upper}
	data1 := sentryDisk{name: "a", upper: a}
	data2 := sentryDisk{name: "b", overlay: true, lower: b, upper: c}
	for _, tc := range []struct {
		root  sentryDisk
		state *os.File
		fresh uint16
		files []*os.File
		args  []string
		tap   string
	}{
		{direct, nil, 4, []*os.File{upper, a, b, c}, []string{"kuasar-mount", "--kuasar-root-ext4", "--upper-fd=3", "--kuasar-disks=61:4,62:5:6", "--kuasar-fresh=4"}, ""},
		{overlay, nil, 5, []*os.File{lower, upper, a, b, c}, []string{"kuasar-mount", "--lower-fd=3", "--upper-fd=4", "--kuasar-disks=61:5,62:6:7", "--kuasar-fresh=5"}, ""},
		{direct, state, 0, []*os.File{upper, state, a, b, c}, []string{"restore", "--direct-io=off", "--background=true", "--kuasar-root-ext4", "--kuasar-upper-fd=3", "--image-path=/proc/self/fd/4", "--kuasar-disks=61:5,62:6:7"}, "--kuasar-tap-fd=8"},
		{overlay, state, 0, []*os.File{lower, upper, state, a, b, c}, []string{"restore", "--direct-io=off", "--background=true", "--kuasar-lower-fd=3", "--kuasar-upper-fd=4", "--image-path=/proc/self/fd/5", "--kuasar-disks=61:6,62:7:8"}, "--kuasar-tap-fd=9"},
	} {
		s := sentryDisks{tc.root, data1, data2}
		files, args, err := s.arguments(tc.state, tc.fresh)
		if err != nil || !slices.Equal(files, tc.files) || !slices.Equal(args, tc.args) {
			t.Fatalf("files %v args %v err %v", files, args, err)
		}
		if tc.state != nil {
			cmd := &exec.Cmd{Args: append(args, "id"), ExtraFiles: files}
			attachSentryQueue(cmd, VMParams{SentryImages: &gvisorstate.Images{}, SnapCfg: &config.SandboxConfig{}})
			if !slices.Contains(cmd.Args, tc.tap) {
				t.Fatalf("TAP offset: %v", cmd.Args)
			}
		}
	}
	closed := file()
	closed.Close()
	for _, s := range []sentryDisks{
		nil, {{}}, {{overlay: true, upper: upper}}, {{lower: lower, upper: upper}},
		{{upper: closed}}, {{upper: state}}, {{overlay: true, lower: upper, upper: upper}},
		{direct, {name: "a", upper: upper}}, {direct, {name: "a", overlay: true, upper: a}},
	} {
		if _, _, err = s.arguments(state, 0); err == nil {
			t.Fatalf("accepted invalid handles %+v", s)
		}
	}
	for _, mask := range []uint16{1, 2, 8} {
		if _, _, err := (sentryDisks{direct, data1, data2}).arguments(nil, mask); err == nil {
			t.Fatalf("accepted invalid fresh overlay mask %d", mask)
		}
	}
	if _, _, err := (sentryDisks{overlay}).arguments(state, 1); err == nil {
		t.Fatal("accepted fresh overlay on restore")
	}
}
