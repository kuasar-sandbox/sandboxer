package artifact

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"golang.org/x/sys/unix"
)

func TestCleanupPreservesCurrentDiskLegacyLiveRoot(t *testing.T) {
	ctx := t.Context()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	directory := t.TempDir()
	private := filepath.Join(directory, ".live")
	if err = os.Mkdir(private, 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(private, "owner.lock"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	ref, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/current-legacy"})
	payload := bytes.Repeat([]byte{0x71}, 4096)
	source, _ := sparse.NewSource(bytes.NewReader(payload), uint64(len(payload)), nil)
	metadata := live.Metadata{Ref: ref.String(), Role: "overlay", Entry: "overlay", Size: source.Size(), PayloadSize: source.Size()}
	received, local, err := storage.ReceiveLive(ctx, private, "legacy", "local", metadata, source)
	if err != nil {
		t.Fatal(err)
	}
	local.Close()
	id := liveRandomID()
	object := liveObjectKey(id, ref)
	legacy := liveOwnerRecord{Version: 1, Owner: "current-legacy", Generation: "old-generation", KeyID: liveKeyID(key),
		Aliases: map[string]string{"old": id}, Bindings: map[string]*liveBinding{id: {ID: id, Scope: strings.Repeat("a", 64)}},
		Entries: map[string]*liveEntryRecord{object: {Binding: id, Input: ref.String(), Source: "old", Metadata: metadata, Received: &received}}}
	if err = writeLiveMetadata(private, "bindings.json", legacy); err != nil {
		t.Fatal(err)
	}
	ref.Source = "old"
	_, portable := publishPortable(t, ref.String())
	portable, err = portable.Checkpointed("")
	if err != nil {
		t.Fatal(err)
	}
	owner, err := diffstore.LockDirectory(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	base := DiffCheckpointBaseID(portable.Boot.Root)
	writer, err := diffstore.Create(filepath.Join(directory, "diffs", "current.diff"), diffstore.Options{DiffID: "current", BaseID: base, LogicalSize: 8192})
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if err = storage.RetainCurrentDisks(ctx, owner, CurrentRun{SandboxID: "current-legacy", InstanceID: "instance", RunID: "run"}, portable, []CurrentDisk{{DiffID: "current", BaseID: base, Capacity: 8192}}, nil); err != nil {
		t.Fatal(err)
	}
	if err = writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err = owner.Close(); err != nil {
		t.Fatal(err)
	}
	checkpoint := Checkpoint{SandboxID: "current-legacy", Directory: directory, Retain: []CheckpointSource{}}
	for i := 0; i < 2; i++ {
		if err = storage.CleanupCheckpoint(ctx, checkpoint); err != nil {
			t.Fatal(err)
		}
		record, err := readLegacyLiveOwnerRecord(directory)
		if err != nil {
			t.Fatal(err)
		}
		if record.Entries[object].Released {
			t.Fatal("current-disk Live root was tombstoned during replanning")
		}
		reader, err := storage.OpenLiveCheckpoint(ctx, directory)
		if err != nil {
			t.Fatal(err)
		}
		stream, _, err := reader.Open(ctx, ref, "")
		if err != nil {
			reader.Close()
			t.Fatal(err)
		}
		data := make([]byte, len(payload))
		_, readErr := stream.ReadAt(ctx, data, 0)
		stream.Close()
		reader.Close()
		if readErr != nil || !bytes.Equal(data, payload) {
			t.Fatalf("current-disk payload lost: %v", readErr)
		}
	}
	if err = os.Remove(filepath.Join(directory, currentDisksName)); err != nil {
		t.Fatal(err)
	}
	if err = storage.CleanupCheckpoint(ctx, checkpoint); err != nil {
		t.Fatal(err)
	}
	record, err := readLegacyLiveOwnerRecord(directory)
	if err != nil || !record.Entries[object].Released {
		t.Fatalf("unreachable Live root retained: %+v %v", record, err)
	}
	carrier, _ := manifest.ParseRef(received.LocalRef)
	if _, err = os.Stat(filepath.Join(private, carrier.Path)); !os.IsNotExist(err) {
		t.Fatalf("unreachable carrier retained: %v", err)
	}
}

func TestLiveFDClaimFollowsChildLifetime(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	ref, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/socket-owner"})
	payload := bytes.Repeat([]byte{0x43}, 4096)
	raw, _ := sparse.NewSource(bytes.NewReader(payload), uint64(len(payload)), nil)
	server, err := live.NewServer(key, map[string]live.OpenArtifact{ref.String(): func(context.Context) (*live.Artifact, error) {
		return &live.Artifact{Metadata: live.Metadata{Ref: ref.String(), Role: "overlay", Entry: "overlay", Size: raw.Size(), PayloadSize: raw.Size()}, Source: raw, Close: func() error { return nil }}, nil
	}}, 2)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	file := os.NewFile(uintptr(pair[0]), "source")
	defer file.Close()
	peer := os.NewFile(uintptr(pair[1]), "peer")
	conn, err := net.FileConn(peer)
	peer.Close()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	go server.ServeConn(ctx, conn)
	duplicate, err := unix.Dup(pair[0])
	if err != nil {
		t.Fatal(err)
	}
	alias := os.NewFile(uintptr(duplicate), "alias")
	defer alias.Close()
	directory := t.TempDir()
	store, err := holder.NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.Sandbox("socket-owner"); err != nil {
		t.Fatal(err)
	}
	binding, err := store.Binding("", "fd", liveKeyID(key), true)
	if err != nil {
		t.Fatal(err)
	}
	setup := &LiveOwner{directory: filepath.Join(directory, ".holder"), record: liveOwnerRecord{Aliases: map[string]string{"": binding.ID}}}
	unblock := blockLiveHolderWrites(t, setup, ref.String())
	opts := LiveOptions{Directory: directory, Owner: "socket-owner", EnableCheckpoint: true, Refs: []string{ref.String()}, Inputs: []live.Input{{Endpoint: live.Endpoint{Network: "fd", FD: pair[0]}}}, Files: map[int]*os.File{pair[0]: file}}
	owner, err := storage.NewLiveOwner(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	defer cleanupLiveHolder(t, owner)
	// Reusing the same already-served inventory needs no second protocol owner.
	reused, err := storage.NewLiveOwner(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	reused.Close()
	marker := filepath.Join(t.TempDir(), "spawned")
	launcher := filepath.Join(t.TempDir(), "launcher")
	if err = os.WriteFile(launcher, []byte(fmt.Sprintf("#!/bin/sh\n: > %q\nexit 1\n", marker)), 0700); err != nil {
		t.Fatal(err)
	}
	for _, closeHandle := range []bool{false, true} {
		if closeHandle {
			if err = owner.Close(); err != nil {
				t.Fatal(err)
			}
		}
		for _, attempt := range []struct {
			file              *os.File
			directory, source string
		}{
			{file, t.TempDir(), ""}, {alias, t.TempDir(), ""}, {alias, directory, "other"},
		} {
			f := attempt.file
			next := opts
			next.Directory = attempt.directory
			next.Executable = launcher
			requested := ref
			requested.Source = attempt.source
			next.Refs = []string{requested.String()}
			next.Inputs = []live.Input{{Source: attempt.source, Endpoint: live.Endpoint{Network: "fd", FD: int(f.Fd())}}}
			next.Files = map[int]*os.File{int(f.Fd()): f}
			second, err := storage.NewLiveOwner(ctx, next)
			if second != nil {
				second.Close()
				cleanupLiveHolder(t, second)
			}
			if err == nil || !strings.Contains(err.Error(), "already has a protocol owner") {
				t.Errorf("second launcher was not rejected before spawn (closed=%v): %v", closeHandle, err)
			}
			if _, err = os.Stat(marker); !os.IsNotExist(err) {
				t.Errorf("conflicting child was spawned (closed=%v): %v", closeHandle, err)
			}
		}
	}
	unblock()
	if err = owner.processes[0].WaitExit(ctx); err != nil {
		t.Fatal(err)
	}
	// The reservation ends with the child, not with the borrowed file/SDK handle.
	for {
		acquired, err := live.AcquireFDs([]*os.File{alias})
		if err == nil {
			for _, c := range acquired {
				c.Close()
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("socket claim survived child exit", err)
		case <-time.After(time.Millisecond):
		}
	}
	reader, err := storage.OpenLiveCheckpoint(ctx, directory)
	if err != nil {
		t.Fatal(err)
	}
	stream, _, err := reader.Open(ctx, ref, "")
	if err != nil {
		reader.Close()
		t.Fatal(err)
	}
	data := make([]byte, len(payload))
	_, err = stream.ReadAt(ctx, data, 0)
	stream.Close()
	reader.Close()
	if err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("original child transfer changed: %v", err)
	}
	if _, err = file.Stat(); err != nil {
		t.Fatal("borrowed source was closed", err)
	}
}

func TestLiveFDClaimReleasedWhenLaunchFails(t *testing.T) {
	for _, script := range []string{"#!/missing-holder-interpreter\n", "#!/bin/sh\nexit 1\n"} {
		t.Run(strings.Fields(script)[0], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			storage, err := NewProcessStorageWithCustomerKey(nil, func() ([32]byte, error) { return [32]byte{1}, nil })
			if err != nil {
				t.Fatal(err)
			}
			defer storage.Close()
			pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
			if err != nil {
				t.Fatal(err)
			}
			file := os.NewFile(uintptr(pair[0]), "source")
			defer file.Close()
			peer := os.NewFile(uintptr(pair[1]), "peer")
			defer peer.Close()
			executable := filepath.Join(t.TempDir(), "launcher")
			if err = os.WriteFile(executable, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			ref, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/failed-launch"})
			opts := LiveOptions{Directory: t.TempDir(), Owner: "failed-launch", Executable: executable, EnableCheckpoint: true, Refs: []string{ref.String()}, Inputs: []live.Input{{Endpoint: live.Endpoint{Network: "fd", FD: pair[0]}}}, Files: map[int]*os.File{pair[0]: file}}
			owner, err := storage.NewLiveOwner(ctx, opts)
			if owner != nil {
				owner.Close()
			}
			if err == nil {
				t.Fatal("failed launcher succeeded")
			}
			for {
				acquired, err := live.AcquireFDs([]*os.File{file})
				if err == nil {
					for _, c := range acquired {
						c.Close()
					}
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("failed launch leaked the socket claim", err)
				case <-time.After(time.Millisecond):
				}
			}
			if _, err = file.Stat(); err != nil {
				t.Fatal("failed launch closed borrowed source", err)
			}
		})
	}
}
