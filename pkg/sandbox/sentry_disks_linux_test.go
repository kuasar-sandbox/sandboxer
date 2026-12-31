package sandbox

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/kuasar-sandbox/sandboxer/internal/diskpolicy"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/internal/gvisorstate"
	"github.com/kuasar-sandbox/sandboxer/pkg/vhost"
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
	if err = preflight(); err != nil {
		t.Fatalf("unbound slot with ext4 root: %v", err)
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

func TestSentrySlotArguments(t *testing.T) {
	dir := t.TempDir()
	file := func() *os.File {
		f, err := os.CreateTemp(dir, "disk")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		return f
	}
	root, state, lower, upper, bound, last := file(), file(), file(), file(), file(), file()
	disks := sentryDisks{
		{upper: root},
		{name: "a", slot: &sentrySlot{declared: 4096}},
		{name: "b", overlay: true, lower: lower, upper: upper},
		{name: "c", slot: &sentrySlot{binding: &config.SlotBinding{ID: "id", SizeBytes: 8192}}, upper: bound},
		{name: "d", slot: &sentrySlot{}},
		{name: "e", upper: last},
	}
	files, args, err := disks.arguments(nil, 4)
	if err != nil || !slices.Equal(files, []*os.File{root, lower, upper, bound, last}) ||
		!slices.Contains(args, "--kuasar-disks=61:s:4096,62:4:5,63:s:0:6964:8192:6,64:s:0,65:7") ||
		!slices.Contains(args, "--kuasar-fresh=4") {
		t.Fatalf("cold launch: %v %v %v", files, args, err)
	}
	files, args, err = disks.arguments(state, 0)
	if err != nil || !slices.Equal(files, []*os.File{root, state, lower, upper, bound, last}) ||
		!slices.Contains(args, "--kuasar-disks=61:s:4096,62:5:6,63:s:0:6964:8192:7,64:s:0,65:8") {
		t.Fatalf("restore: %v %v %v", files, args, err)
	}
	if _, _, err := disks.arguments(nil, 2); err == nil {
		t.Fatal("slot accepted a fresh overlay mask")
	}
	for _, d := range []sentryDisk{
		{name: "a", slot: disks[1].slot, upper: bound},
		{name: "a", slot: disks[3].slot},
		{name: "a", slot: disks[3].slot, lower: lower, upper: bound, overlay: true},
		{name: "a", slot: disks[3].slot, upper: root},
	} {
		if _, _, err := (sentryDisks{disks[0], d}).arguments(nil, 0); err == nil {
			t.Fatalf("invalid slot handles: %+v", d)
		}
	}
	empty := sentryDisks{disks[1], disks[4]}
	if err := errors.Join(empty.fence(t.Context()), empty.resume(), empty.close()); err != nil {
		t.Fatal(err)
	}
}

func TestSentrySlotPreflight(t *testing.T) {
	size := "8KiB"
	slot := &config.DiskSlotConfig{Size: &size}
	binding := &config.SlotBinding{ID: "saved", SourceID: "source", SizeBytes: 8192}
	cfg := &config.SandboxConfig{}
	cfg.Boot.Root.Overlay = &config.OverlayConfig{}
	cfg.Boot.Disks = []config.DiskConfig{
		{Name: "empty", Slot: &config.DiskSlotConfig{}},
		{Name: "bound", Slot: slot, Binding: binding, PureBlock: true},
	}
	if err := validateSentryDisks(cfg); err != nil {
		t.Fatal(err)
	}
	for _, d := range []config.DiskConfig{
		{Name: "bad", Binding: binding},
		{Name: "bad", Slot: slot, RootConfig: config.RootConfig{Overlay: &config.OverlayConfig{}}},
		{Name: "bad", Slot: slot, Disk: &config.DiskV1{}},
		{Name: "bad", Slot: slot, PureBlock: true},
		{Name: "bad", Slot: slot, PureBlock: true, Binding: &config.SlotBinding{ID: "x", SourceID: "src", SizeBytes: 4096}},
	} {
		cfg.Boot.Disks = []config.DiskConfig{d}
		if err := validateSentryDisks(cfg); err == nil {
			t.Fatalf("accepted invalid slot: %+v", d)
		}
	}
}

// Simulate a committed writer with a lost acknowledgement. The test command
// writes through FD 3 and exits unsuccessfully on its first invocation.
func TestSentrySlotPendingRetry(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	f, err := os.CreateTemp(dir, "writer")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	client, peer := sessionPair(t)
	go func() {
		for i := range 2 {
			var msg [256]byte
			var rights [128]byte
			n, m, flags, _, e := peer.ReadMsgUnix(msg[:], rights[:])
			if e != nil {
				return
			}
			cms, err := unix.ParseSocketControlMessage(rights[:m])
			if err != nil || len(cms) != 1 {
				peer.Close()
				return
			}
			fds, err := unix.ParseUnixRights(&cms[0])
			if err != nil || len(fds) != 2 {
				peer.Close()
				return
			}
			ack, file := os.NewFile(uintptr(fds[0]), "reply"), os.NewFile(uintptr(fds[1]), "upper")
			if flags&(unix.MSG_CTRUNC|unix.MSG_TRUNC) != 0 || string(msg[:n]) != `["kuasar-mount","--kuasar-slot=1:6c617465:6964:1048576:3"]` {
				ack.WriteString("invalid slot or malformed request " + string(msg[:n]))
				file.Close()
				ack.Close()
				return
			}
			_, err = file.WriteString("x")
			file.Close()
			if err == nil && i == 1 {
				ack.WriteString("ok")
			}
			// Deliberately lose the first acknowledgement after the successful hand-off.
			ack.Close()
		}
	}()
	size := int64(1 << 20)
	req := BindDiskRequest{SlotName: "late", Disk: config.DiskV1{Kind: "disk", Version: 1, Size: &size}}
	binding := &config.SlotBinding{ID: "id", SourceID: req.Disk.Identity(), SizeBytes: size}
	h := &SnapshotHandler{EnableCheckpoint: true, sentry: &sentryProcess{
		session: client.session, dir: dir, id: "sandbox", disks: sentryDisks{
			{}, {name: "other", slot: &sentrySlot{}},
			{name: "late", slot: &sentrySlot{binding: binding, pending: true}, upper: f},
		},
	}}
	r := &Runtime{state: runtimeRunning, lifeCtx: ctx, diskBackends: &vhost.BackendSet{}, diskSnapshot: h}
	h.runtime = r
	r.diskInventory = []diskEntry{
		{DiskState: ctl.DiskState{Name: "other", State: diskUnbound}, reserved: true},
		{DiskState: ctl.DiskState{Name: "late", Ordinal: 1, State: diskReady, SizeBytes: &size}, reserved: true, sourceID: binding.SourceID},
	}
	if err := r.BindDisk(ctx, req); !errors.Is(err, ctl.ErrDiskPending) {
		t.Fatalf("failed handoff: %v", err)
	}
	if _, err := r.ListDataDisks(ctx); !errors.Is(err, ctl.ErrDiskPending) {
		t.Fatalf("reported ready before acknowledgement: %v", err)
	}
	if _, err := h.Handle(ctl.Request{Type: ctl.TypeCheckpointSnapshotRequest, CheckpointID: "cut"}); !errors.Is(err, ctl.ErrDiskPending) || h.capture.runtimeOutcome != ctl.RuntimeUnchanged {
		t.Fatalf("capture during handoff: %v %q", err, h.capture.runtimeOutcome)
	}
	conflict := req
	conflict.Disk.DiffTemplate = "file:///other"
	if err := r.BindDisk(ctx, conflict); !errors.Is(err, ctl.ErrDiskConflict) {
		t.Fatalf("conflicting bind: %v", err)
	}
	live := req
	live.AttemptID = ctl.NewBindAttemptID()
	if err := r.BindDisk(ctx, live); !errors.Is(err, ctl.ErrDiskUnsupported) {
		t.Fatalf("Live bind: %v", err)
	}
	for range 2 {
		if err := r.BindDisk(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	if report, err := r.ListDataDisks(ctx); err != nil || report.Disks[1].State != diskReady {
		t.Fatalf("acknowledged state: %v %v", report, err)
	}
	if data, err := os.ReadFile(f.Name()); err != nil || string(data) != "xx" {
		t.Fatalf("expected exactly two handoffs of the same descriptor: %q %v", data, err)
	}
}
