package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
	"golang.org/x/sys/unix"
)

func liveTestPublisher(t *testing.T) *Publisher {
	t.Helper()
	storage, err := NewProcessStorage(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { storage.Close() })
	p, err := NewPublisher(storage, PublicationTarget{Kind: PublicationLive}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	return p
}

func TestLivePlanKeepsMetadataProvenAndExplicitlyUnverifiedRewrites(t *testing.T) {
	for _, test := range []struct {
		name    string
		value   byte
		skip    bool
		failure bool
	}{
		{"metadata proof", 0x42, false, false},
		{"would scan payload", 0x43, false, true},
		{"explicit assertion", 0x43, true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			sink := snapshot.NewFileSink(dir, "rewrite", nil, false, nil)
			defer sink.Close()
			old, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(bytes.Repeat([]byte{0x42}, 8192)), nil)
			if err != nil {
				t.Fatal(err)
			}
			replacement, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(bytes.Repeat([]byte{test.value}, 8192)), nil)
			if err != nil {
				t.Fatal(err)
			}
			// Equal content may have the same canonical file name. Copy the
			// carrier under another protected spelling to exercise replacement.
			parsed, _ := manifest.ParseRef(replacement)
			from := filepath.Join(dir, parsed.Path)
			body, err := os.ReadFile(from)
			if err != nil {
				t.Fatal(err)
			}
			parsed.Path = "replacement.overlay"
			if err = os.WriteFile(filepath.Join(dir, parsed.Path), body, 0600); err != nil {
				t.Fatal(err)
			}
			replacement = parsed.String()
			runtime, _ := publishPortable(t, old)
			source, err := sandboxfile.BuildSource(publishSource(t, bytes.Repeat([]byte{0x31}, 8192)), nil, runtime)
			if err != nil {
				t.Fatal(err)
			}
			_, path, err := sink.AbsorbSandbox(ctx, source)
			if err != nil {
				t.Fatal(err)
			}
			p := liveTestPublisher(t)
			plan, err := p.PlanLive(ctx, FrozenPublishSource{Reference: path}, RewriteOptions{Replacements: []RefReplacement{{Old: old, New: replacement}}, SkipVerify: test.skip})
			if test.failure {
				if err == nil || !strings.Contains(err.Error(), "requires payload reads") {
					t.Fatalf("missing fast-path diagnostic: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer plan.Close()
			found := false
			for _, object := range plan.owner.objects {
				if object.metadata.Role != "overlay" {
					continue
				}
				found = true
				var b [1]byte
				if _, err := object.source.ReadAt(ctx, b[:], 4096); err != nil || b[0] != test.value {
					t.Fatalf("rewrite plan lost source pin: %x %v", b, err)
				}
			}
			if !found {
				t.Fatal("missing replacement in service inventory")
			}
		})
	}
}

func TestLivePlanDeterministicSnapshotAndReadAfterPlanning(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()
	sink := snapshot.NewFileSink(dir, "fixture", nil, false, nil)
	defer sink.Close()
	base, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(bytes.Repeat([]byte{0x42}, 8192)), nil)
	if err != nil {
		t.Fatal(err)
	}
	runtime, _ := publishPortable(t, base)
	eSource, err := sandboxfile.BuildSource(publishSource(t, bytes.Repeat([]byte{0x43}, 8192)), nil, runtime)
	if err != nil {
		t.Fatal(err)
	}
	e, _, err := sink.AbsorbSandbox(ctx, eSource)
	if err != nil {
		t.Fatal(err)
	}
	sc, _ := snapshot.MarshalConfig(&snapshot.Config{Version: snapshot.SnapshotConfigVersion, SandboxRef: e})
	sSource, err := snapshotfile.BuildSource(publishSource(t, bytes.Repeat([]byte{0x44}, 8192)), []byte("{}"), []byte("{}"), sc)
	if err != nil {
		t.Fatal(err)
	}
	s, path, err := sink.AbsorbSnapshot(ctx, sSource)
	if err != nil {
		t.Fatal(err)
	}
	if err = sink.CommitSnapshot(ctx, s, path); err != nil {
		t.Fatal(err)
	}
	p := liveTestPublisher(t)
	first, err := p.PlanLive(ctx, FrozenPublishSource{Reference: path}, RewriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	managed, err := p.PlanCheckpointLive(ctx, FrozenPublishSource{Reference: path}, "source", "version")
	if err != nil {
		t.Fatal(err)
	}
	cp, err := managed.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(cp.Report.SnapshotRef, "@runtime:runtime.bundle:digest:"+publishTestSHA) {
		t.Fatal(cp.Report.SnapshotRef)
	}
	er, err := cp.SandboxReport()
	if err != nil || er.SnapshotRef != "" || len(er.LiveRefs) != 2 {
		t.Fatal(er, err)
	}
	if err = managed.Close(); err != nil {
		t.Fatal(err)
	}
	firstReport, _ := json.Marshal(first.Report)
	if err = first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := p.PlanLive(ctx, FrozenPublishSource{Reference: path}, RewriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	secondReport, _ := json.Marshal(second.Report)
	if !bytes.Equal(firstReport, secondReport) || len(second.References()) != 3 {
		t.Fatalf("unstable/incomplete plan: %s / %s", firstReport, secondReport)
	}
	key := [32]byte{1}
	server, err := second.Server(key, 1)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		c, err := listener.Accept()
		if err == nil {
			server.ServeConn(ctx, c)
		}
	}()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	client, err := live.NewSession(ctx, conn, key, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { client.Close(); cancel(); <-done }()
	for _, raw := range second.References() {
		source, err := client.Open(ctx, raw, false)
		if err != nil {
			t.Fatal(err)
		}
		body, err := readPublishSource(ctx, source)
		if err != nil {
			t.Fatal(err)
		}
		switch source.Metadata().Role {
		case "S":
			root, cfg := openRecordedSnapshot(t, body)
			if cfg.SandboxRef != second.Report.SandboxRef || body[0] != 0x44 {
				t.Fatal("snapshot graph/payload mismatch")
			}
			root.Close()
		case "E":
			root := openRecordedSandbox(t, body)
			if !strings.HasPrefix(root.Portable.Boot.Root.BaseFromRefs[0], "live://") || body[0] != 0x43 {
				t.Fatal("sandbox graph/payload mismatch")
			}
			root.Close()
		case "overlay":
			if body[0] != 0x42 {
				t.Fatal("overlay payload mismatch")
			}
		default:
			t.Fatal("unexpected service role", source.Metadata().Role)
		}
		source.Close()
	}
}

func TestLivePlanCheckpointGenerationAndSelectedDisk(t *testing.T) {
	ctx := context.Background()
	f := newDiffCheckpointFixture(t)
	p := liveTestPublisher(t)
	if _, err := p.PlanLive(ctx, FrozenPublishSource{Reference: f.path}, RewriteOptions{}); err == nil || !strings.Contains(err.Error(), "缺少稳定冻结身份") {
		t.Fatal("old checkpoint must not be upgraded or scanned", err)
	}
	f.cp.Generation = sandboxfile.NewFrozenGeneration()
	write := func() string {
		source, err := sandboxfile.BuildCheckpointSource(ctx, f.cfg, f.cp)
		if err != nil {
			t.Fatal(err)
		}
		sink := snapshot.NewFileSink(f.dir, "live-fixture", nil, false, nil)
		defer sink.Close()
		ref, path, err := sink.AbsorbSandbox(ctx, source)
		if err == nil {
			err = sink.CommitSandbox(ctx, ref, path)
		}
		if err != nil {
			t.Fatal(err)
		}
		return path
	}
	path := write()
	managed, err := p.PlanCheckpointLive(ctx, FrozenPublishSource{Reference: path}, "source", f.cp.CheckpointID)
	if err != nil {
		t.Fatal(err)
	}
	cp, err := managed.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if err = managed.Close(); err != nil {
		t.Fatal(err)
	}
	disk, report, err := cp.SelectDisk("data-a")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"source", "another"} {
		selected, e := p.PlanCheckpointLive(ctx, FrozenPublishSource{Reference: path, DiskName: "data-a"}, id, f.cp.CheckpointID)
		if e != nil {
			t.Fatal(e)
		}
		want, _ := json.Marshal(disk)
		got, _ := json.Marshal(selected.Disk)
		same := bytes.Equal(want, got) && reflect.DeepEqual(report.LiveRefs, selected.References())
		if same != (id == "source") {
			t.Fatalf("wrong projection for %s: %+v %+v vs %+v %+v", id, disk, report, *selected.Disk, selected.DiskReport)
		}
		if e = selected.Close(); e != nil {
			t.Fatal(e)
		}
	}
	plan, err := p.PlanLive(ctx, FrozenPublishSource{Reference: path, DiskName: "data-a"}, RewriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Disk == nil || len(plan.References()) != 1 {
		t.Fatal("selected disk opened unrelated graph", plan.References())
	}
	before := plan.References()
	if _, err := f.stores[1].WriteAt(bytes.Repeat([]byte{9}, 4096), 0); err != nil {
		t.Fatal(err)
	}
	object := plan.owner.objects[before[0]]
	data := make([]byte, 4096)
	if _, err := object.source.ReadAt(ctx, data, 0); err != nil || data[0] != 2 {
		t.Fatal("fixed view changed", err)
	}
	if err := plan.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := p.PlanLive(ctx, FrozenPublishSource{Reference: path, DiskName: "data-a"}, RewriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, again.References()) {
		t.Fatal("active writes changed frozen reference")
	}
	again.Close()
	f.cp.Generation = sandboxfile.NewFrozenGeneration()
	newPath := write()
	newPlan, err := p.PlanLive(ctx, FrozenPublishSource{Reference: newPath, DiskName: "data-a"}, RewriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer newPlan.Close()
	if reflect.DeepEqual(before, newPlan.References()) {
		t.Fatal("new generation reused old ref")
	}
}

type liveMetadataOnlySource struct {
	sparse.Source
	payload      uint64
	payloadReads int
}

func (s *liveMetadataOnlySource) PayloadCommitment() (uint64, [32]byte, bool) {
	return s.payload, [32]byte{}, false
}
func (s *liveMetadataOnlySource) TarStreamDigest(string) ([32]byte, bool) { return [32]byte{}, false }
func (s *liveMetadataOnlySource) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if off < s.payload {
		s.payloadReads++
		return 0, errors.New("payload pre-read")
	}
	return s.Source.ReadAt(ctx, b, off)
}

func TestLivePlanIdentityReadsOnlyMetadataAndBindsRewrittenTail(t *testing.T) {
	ctx := context.Background()
	target := newLivePublishTarget()
	defer target.Close()
	makeSource := func(tail byte) *liveMetadataOnlySource {
		body := make([]byte, 8193)
		body[8192] = tail
		return &liveMetadataOnlySource{Source: publishSource(t, body), payload: 8192}
	}
	a, b := makeSource(1), makeSource(2)
	id := liveIdentity{Anchor: "fixed-generation"}
	first, err := target.put(ctx, RoleSandbox, a, id)
	if err != nil {
		t.Fatal(err)
	}
	second, err := target.put(ctx, RoleSandbox, b, id)
	if err != nil {
		t.Fatal(err)
	}
	if a.payloadReads+b.payloadReads != 0 || first == second {
		t.Fatal("identity scanned payload or ignored rewritten metadata")
	}
	ref, _ := manifest.ParseRef(first)
	if ref.Digest != "" {
		t.Fatal("planner invented a content digest")
	}
}

func TestLiveFilePinRejectsWriterAndInvalidatesOnLeaseBreak(t *testing.T) {
	path := filepath.Join(t.TempDir(), "source")
	if err := os.WriteFile(path, []byte("immutable"), 0600); err != nil {
		t.Fatal(err)
	}
	writer, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if pin, err := pinLiveFile(path); err == nil {
		pin.Close()
		t.Fatal("accepted a mutable source")
	}
	writer.Close()
	pin, err := pinLiveFile(path)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	fd, err := unix.Open(path, unix.O_WRONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err == nil {
		unix.Close(fd)
		t.Fatal("writer passed read lease")
	}
	if !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for pin.check() == nil && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if pin.check() == nil {
		t.Fatal("lease break did not invalidate source")
	}
}
