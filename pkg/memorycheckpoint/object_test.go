package memorycheckpoint

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func preparedSource(t *testing.T, flags int) (*os.File, *os.File, Descriptor) {
	t.Helper()
	fd, err := unix.MemfdCreate("sentry-memory", unix.MFD_CLOEXEC|flags)
	if err != nil {
		t.Fatal(err)
	}
	live := os.NewFile(uintptr(fd), "sentry-memory")
	t.Cleanup(func() { live.Close() })
	if err := live.Truncate(4096); err != nil {
		t.Fatal(err)
	}
	ro, err := ReadOnlyMemfd(fd)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ro.Close() })

	d := Descriptor{Version: Version, MemoryID: "mem", CheckpointID: "cp", Size: 4096, MapRef: "file://capture.map@digest:" + strings.Repeat("a", 64)}
	return live, ro, d
}

func TestPreparedVersionedRecordDefersGeometrySeal(t *testing.T) {
	dir := t.TempDir()
	live, ro, d := preparedSource(t, unix.MFD_ALLOW_SEALING)
	prepare := func(file *os.File) (FrozenObject, error) {
		record, err := PreparedVersionedRecord(dir, "owner", d, file, "S", "E", "", "", nil, CaptureIdentity{})
		var obj FrozenObject
		if err == nil {
			err = json.Unmarshal(record.Origin.Descriptor, &obj)
		}
		return obj, err
	}
	if _, err := prepare(live); err == nil {
		t.Fatal("accepted writable handoff")
	}
	obj, err := prepare(ro)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VersionedRecord(dir, "owner", d, ro, "S", "E", "", "", nil, CaptureIdentity{}); err == nil {
		t.Fatal("KVM accepted unsealed geometry")
	}
	if err := ValidateInherited(ro, obj); err == nil {
		t.Fatal("Holder accepted unsealed geometry")
	}

	// A cancelled proposal leaves the producer free to resize its source.
	if err := live.Truncate(8192); err != nil {
		t.Fatal(err)
	}
	if _, err := prepare(ro); err == nil {
		t.Fatal("accepted mismatched size")
	}
	d.Size = 8192
	next, err := prepare(ro)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := unix.FcntlInt(live.Fd(), unix.F_ADD_SEALS, unix.F_SEAL_GROW|unix.F_SEAL_SHRINK); err != nil {
		t.Fatal(err)
	}
	if err := ValidateInherited(ro, obj); err == nil {
		t.Fatal("accepted stale size")
	}
	if err := ValidateInherited(ro, next); err != nil {
		t.Fatal(err)
	}
	if _, err := VersionedRecord(dir, "owner", d, ro, "S", "E", "", "", nil, CaptureIdentity{}); err != nil {
		t.Fatal(err)
	}
}

func TestPreparedVersionedRecordRejectsUnsealableSource(t *testing.T) {
	// MFD_ALLOW_SEALING omitted: F_SEAL_SEAL is already set at creation.
	_, ro, d := preparedSource(t, 0)
	if _, err := PreparedVersionedRecord(t.TempDir(), "owner", d, ro, "S", "E", "", "", nil, CaptureIdentity{}); err == nil || !strings.Contains(err.Error(), "cannot be sealed") {
		t.Fatalf("unsealable source: %v", err)
	}
}
