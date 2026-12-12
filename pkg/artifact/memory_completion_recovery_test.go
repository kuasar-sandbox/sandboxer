package artifact

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"golang.org/x/sys/unix"
)

// The real saver registers its immutable DIFF version, then loses all volatile
// inputs before the Holder can publish completion. No consumer or Holder restart
// repairs the fixture before the operation under test.
func TestMemoryVersionCompletionRecovery(t *testing.T) {
	for _, consumer := range []string{"capture", "contended-capture", "snapshot"} {
		for _, encrypted := range []bool{false, true} {
			name := consumer + "/plain"
			if encrypted {
				name = consumer + "/encrypted"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				f := newVersionFixture(t)
				f.skipCompletion = true
				f.captureIdentity = memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: "sid"}}
				if encrypted {
					key := [32]byte{4, 2, 1}
					cfg := func() ([32]byte, error) { return key, nil }
					codec, err := manifestcrypto.NewTarStreamCodec(key)
					if err != nil {
						t.Fatal(err)
					}
					storage, err := NewProcessStorageWithLocalAccess(nil, cfg, codec, false)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { storage.Close() })
					f.storage = storage
				}
				ref, record := f.capture(t, "C1", "", "abcd", 3, 3, 4)
				if record.Complete || len(record.Versions) != 1 {
					t.Fatalf("fixture already completed: %+v", record)
				}
				if consumer == "snapshot" {
					opened := f.open(t, ref)
					defer opened.Close()
					data := make([]byte, 1)
					if _, err := opened.Memory.ReadAt(ctx, data, 4096); err != nil || data[0] != 'b' {
						t.Fatalf("recovered content: %q %v", data, err)
					}
				} else {
					group := memoryRecoveryGroup(t, f, ref, record)
					if consumer == "contended-capture" {
						claim, err := f.records.Claim([]holder.Record{record}, false)
						if err != nil {
							t.Fatal(err)
						}
						captured, err := f.storage.ReadCheckpointCapture(ctx, f.directory, CurrentRun{SandboxID: "sid"}, "C1", group.ID)
						claim.Close()
						if !errors.Is(err, holder.ErrInUse) || captured != nil {
							t.Fatalf("busy memory writer became loss: %+v %v", captured, err)
						}
						pending, err := f.records.Read(record.ID)
						if err != nil || pending.Complete {
							t.Fatalf("busy writer was repaired: %+v %v", pending, err)
						}
					}
					var captured *CaptureRecord
					var err error
					if encrypted {
						captured, err = ReadCheckpointCapture(ctx, f.directory, CurrentRun{SandboxID: "sid"}, "C1", group.ID)
						if !errors.Is(err, diffstore.ErrEncryptionRequired) || captured != nil {
							t.Fatalf("keyless recovery: %+v %v", captured, err)
						}
					}
					for range 2 {
						captured, err = f.storage.ReadCheckpointCapture(ctx, f.directory, CurrentRun{SandboxID: "sid"}, "C1", group.ID)
						if err != nil || captured == nil || !captured.FileReady || captured.Lost() {
							t.Fatalf("persisted memory became loss: %+v %v", captured, err)
						}
					}
				}
				completed, err := f.records.Read(record.ID)
				if err != nil || !completed.Complete {
					t.Fatalf("memory completion absent: %+v %v", completed, err)
				}
				view, err := f.storage.openMemoryVersion(ctx, f.directory, completed)
				if err != nil {
					t.Fatal(err)
				}
				defer view.Close()
				data := make([]byte, 1)
				if _, err = view.ReadAt(ctx, data, 4096); err != nil || data[0] != 'b' {
					t.Fatalf("wrong cumulative version: %q %v", data, err)
				}
			})
		}
	}
}

func memoryRecoveryGroup(t *testing.T, f *versionFixture, ref string, record holder.Record) checkpoint.Manifest {
	t.Helper()
	ctx := context.Background()
	object, _, err := memorycheckpoint.ReadObject(f.directory, record.ID)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(f.directory, "diffs")
	if err = os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	disk, err := diffstore.Create(filepath.Join(dir, "root.diff"), diffstore.Options{DiffID: "root", BaseID: "base", LogicalSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if err = disk.Checkpoint(ctx, "C1"); err != nil {
		t.Fatal(err)
	}
	view, err := disk.Export(ctx, "C1")
	if err != nil {
		t.Fatal(err)
	}
	generation := view.FrozenGeneration()
	info := disk.Info()
	view.Close()
	disk.Close()
	g := checkpoint.Manifest{Version: 1, ID: record.Owner, CheckpointID: "C1", Generation: sandboxfile.NewFrozenGeneration(), SandboxRef: object.SandboxRef, SnapshotRef: ref, DirectoryIdentity: "directory", Producer: object.Producer, Capture: object.Capture, Memory: &record, Disks: []checkpoint.Disk{{ID: checkpoint.DiskID(record.Owner, "root"), Name: "root", Role: "overlay", Generation: generation, Info: info, Data: checkpoint.FileIdentity{Inode: 1}}}}
	if err = checkpoint.Commit(f.directory, g); err != nil {
		t.Fatal(err)
	}
	if err = g.EnsureMembers(f.directory); err != nil {
		t.Fatal(err)
	}
	if err = f.records.Update(g.ID, g.ID, func(r *holder.Record) error { r.ExecutionRetired = true; return nil }); err != nil {
		t.Fatal(err)
	}
	return g
}

func TestMemoryVersionRecoveryPreservesUnknownAndLoss(t *testing.T) {
	for _, scenario := range []string{"missing-version", "wrong-baseline", "canceled-open"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			f := newVersionFixture(t)
			f.skipCompletion = true
			f.captureIdentity = memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: "sid"}}
			ref, record := f.capture(t, "C1", "", "abcd", 3, 3, 4)
			g := memoryRecoveryGroup(t, f, ref, record)
			output := record.Versions[0]
			name := filepath.Join(f.directory, output.Path)
			switch scenario {
			case "missing-version":
				backend, err := diffstore.Open(name, diffstore.Options{DiffID: output.DiffID, BaseID: memoryBaseID(nil), LogicalSize: 4 * 4096})
				if err != nil {
					t.Fatal(err)
				}
				err = backend.DeleteCheckpoint(ctx, "C1")
				err = errors.Join(err, backend.Close())
				if err != nil {
					t.Fatal(err)
				}
			case "wrong-baseline":
				if err := os.Remove(name); err != nil {
					t.Fatal(err)
				}
				backend, err := diffstore.Create(name, diffstore.Options{DiffID: output.DiffID, BaseID: "wrong-baseline", LogicalSize: 4 * 4096})
				if err != nil {
					t.Fatal(err)
				}
				err = backend.Checkpoint(ctx, "C1")
				err = errors.Join(err, backend.Close())
				if err != nil {
					t.Fatal(err)
				}
			case "canceled-open":
				lock, err := os.OpenFile(name+".lock", os.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				defer lock.Close()
				if err = unix.FcntlFlock(lock.Fd(), unix.F_OFD_SETLK, &unix.Flock_t{Type: unix.F_WRLCK, Start: 1, Len: 1}); err != nil {
					t.Fatal(err)
				}
				timed, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
				defer cancel()
				// The existing storage opener waits for the metadata transaction.
				// Release it after cancellation and require repair to recheck before commit.
				released := make(chan struct{})
				go func() { <-timed.Done(); lock.Close(); close(released) }()
				captured, err := f.storage.ReadCheckpointCapture(timed, f.directory, CurrentRun{SandboxID: "sid"}, "C1", g.ID)
				<-released
				if !errors.Is(err, context.DeadlineExceeded) || captured != nil {
					t.Fatalf("blocked verification lost cancellation: %+v %v", captured, err)
				}
				current, err := f.records.Read(record.ID)
				if err != nil || current.Complete {
					t.Fatalf("canceled verification published: %+v %v", current, err)
				}
			}
			captured, err := f.storage.ReadCheckpointCapture(ctx, f.directory, CurrentRun{SandboxID: "sid"}, "C1", g.ID)
			switch scenario {
			case "missing-version":
				if err != nil || captured == nil || !captured.Lost() || captured.FileReady {
					t.Fatalf("missing version was revived: %+v %v", captured, err)
				}
			case "wrong-baseline":
				if !errors.Is(err, holder.ErrConflict) || captured != nil {
					t.Fatalf("wrong baseline accepted: %+v %v", captured, err)
				}
			case "canceled-open":
				if err != nil || captured == nil || !captured.FileReady || captured.Lost() {
					t.Fatalf("canceled verification did not retry: %+v %v", captured, err)
				}
			}
			current, err := f.records.Read(record.ID)
			if err != nil || current.Complete != (scenario == "canceled-open") {
				t.Fatalf("wrong completion: %+v %v", current, err)
			}
		})
	}
}
