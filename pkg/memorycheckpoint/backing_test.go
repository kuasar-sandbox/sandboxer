package memorycheckpoint

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
)

func TestMapCodecGeometryAndOverlap(t *testing.T) {
	v := &memory.CaptureView{Size: 9 * 4096, Materialized: []byte{0x81, 1}, Dirty: []byte{1, 0}, Released: []byte{0x82, 1}, WorkingSetOnly: true}
	b, err := EncodeMap(v)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeMap(b, v.Size)
	if err != nil || !reflect.DeepEqual(got, v) {
		t.Fatalf("round trip=%+v %v", got, err)
	}
	for _, mutate := range []func([]byte){func(b []byte) { b[24] = 2 }, func(b []byte) { b[25] = 1 }, func(b []byte) { b[len(b)-1] |= 0x80 }, func(b []byte) { b[8]++ }} {
		bad := bytes.Clone(b)
		mutate(bad)
		if _, err := DecodeMap(bad, v.Size); err == nil {
			t.Fatal("invalid map accepted")
		}
	}
}

func testHolderIdentity(t *testing.T, dir, checkpointID string, start uint64, memoryID ...string) HolderIdentity {
	t.Helper()
	id := "mem"
	if len(memoryID) != 0 {
		id = memoryID[0]
	}
	p, err := RecordPath(dir, checkpointID, id)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
		t.Fatal(err)
	}
	pin, err := os.OpenFile(p+".legacy-pin", os.O_CREATE|os.O_RDWR, 0600)
	ramID := FileIdentity{Device: 1, Inode: 1}
	if err != nil {
		t.Fatal(err)
	}
	if err := pin.Close(); err != nil {
		t.Fatal(err)
	}
	dirPath := t.TempDir()
	var st unix.Stat_t
	if err := unix.Stat(dirPath, &st); err != nil {
		t.Fatal(err)
	}
	return HolderIdentity{PID: os.Getpid(), StartTime: start, SocketPath: filepath.Join(dirPath, holderSocketName), Directory: HolderDirectoryIdentity{Path: dirPath, Device: uint64(st.Dev), Inode: st.Ino}, RAMLock: ramID}
}

func testRecord(t *testing.T, dir string) *RecordWriter {
	t.Helper()
	start, err := ProcessStartTime(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	w, err := CreateRecord(dir, CaptureRecord{Version: 1, Producer: RunIdentity{SandboxID: "sid", InstanceID: "instance", RunID: "run"}, CheckpointID: "cp", MemoryID: "mem", Epoch: 1, Holder: testHolderIdentity(t, dir, "cp", start)})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestCaptureRecordFactsAndUnknownWait(t *testing.T) {
	dir := t.TempDir()
	w := testRecord(t, dir)
	defer w.Close()
	if err := w.Update(func(r *CaptureRecord) { r.FileReady = true }); err == nil {
		t.Fatal("file ready without payload accepted")
	}
	if _, err := WaitCurrent(context.Background(), dir, "sid", true); !errors.Is(err, ErrLegacyActive) {
		t.Fatalf("pending=%v", err)
	}
	if err := w.Update(func(r *CaptureRecord) { r.Aborted = true }); err != nil {
		t.Fatal(err)
	}
	if _, err := WaitCurrent(context.Background(), dir, "sid", true); err != nil {
		t.Fatal(err)
	}
	if err := w.Update(func(r *CaptureRecord) { r.Aborted = false }); err == nil {
		t.Fatal("aborted capture resurrected")
	}
	if err := os.WriteFile(w.Path(), []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := WaitCurrent(context.Background(), dir, "sid", true); err == nil {
		t.Fatal("unknown record treated as ready")
	}
}

func TestCurrentLocatorCannotHideMissingRecord(t *testing.T) {
	dir := t.TempDir()
	w := testRecord(t, dir)
	defer w.Close()
	if err := os.Remove(w.Path()); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadCurrent(dir); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dangling locator treated as absence: %v", err)
	}
}

func TestCheckpointLogicalIDIsNotAPath(t *testing.T) {
	dir := t.TempDir()
	for _, id := range []string{"检查点/第一轮", "../outside", ".", "name with spaces"} {
		path, err := RecordPath(dir, id, "mem")
		if err != nil {
			t.Fatal(err)
		}
		if filepath.Dir(filepath.Dir(path)) != filepath.Join(dir, "memory") || filepath.Base(path) != "mem.json" {
			t.Fatalf("unsafe record path %q", path)
		}
	}
}
