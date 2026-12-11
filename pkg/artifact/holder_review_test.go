package artifact

import (
	"bytes"
	"context"
	"errors"
	"golang.org/x/sys/unix"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

func TestLauncherReusesActiveBatchAndExplicitlyRecreatesDeletedLive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	var refs []string
	objects := map[string]live.OpenArtifact{}
	for _, id := range []string{"A", "B"} {
		ref, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/" + id})
		refs = append(refs, ref.String())
		data := bytes.Repeat([]byte(id), 8192)
		raw, err := sparse.NewSource(bytes.NewReader(data), uint64(len(data)), nil)
		if err != nil {
			t.Fatal(err)
		}
		objects[ref.String()] = func(context.Context) (*live.Artifact, error) {
			return &live.Artifact{Metadata: live.Metadata{Ref: ref.String(), Role: "overlay", Entry: "overlay", Size: uint64(len(data)), PayloadSize: uint64(len(data))},
				Source: raw, Close: func() error { return nil }}, nil
		}
	}
	server, err := live.NewServer(key, objects, 4)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go server.ServeConn(ctx, conn)
		}
	}()
	endpoint, _ := live.ParseEndpoint("tcp:" + listener.Addr().String())
	input := live.Input{Endpoint: endpoint}
	opts := LiveOptions{Directory: t.TempDir(), Owner: "review", Mode: "local", EnableCheckpoint: true, Inputs: []live.Input{input}}
	setup, err := storage.NewLiveOwner(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer setup.Close()
	unblock := blockLiveHolderWrites(t, setup, refs...)
	opts.Refs = refs[:1]
	first, err := storage.NewLiveOwner(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	defer cleanupLiveHolder(t, first)
	store, err := holder.NewStore(opts.Directory)
	if err != nil {
		t.Fatal(err)
	}
	binding, _ := store.Binding("", "", liveKeyID(key), false)
	aRef, _ := manifest.ParseRef(refs[0])
	aID := liveObjectKey(binding.ID, aRef)
	before, err := store.Read(aID)
	if err != nil || before.Provider == nil {
		t.Fatalf("%+v %v", before, err)
	}
	for _, requested := range [][]string{refs[:1], refs} {
		opts.Refs = requested
		next, err := storage.NewLiveOwner(ctx, opts)
		if err != nil {
			t.Fatal(err)
		}
		defer next.Close()
		defer cleanupLiveHolder(t, next)
		after, err := store.Read(aID)
		if err != nil || after.Owner != before.Owner || after.Provider.Ref != before.Provider.Ref || *after.Provider.Peer != *before.Provider.Peer || after.Complete {
			t.Fatalf("existing A was replaced: %+v %v", after, err)
		}
	}
	bRef, _ := manifest.ParseRef(refs[1])
	b, err := store.Read(liveObjectKey(binding.ID, bRef))
	if err != nil || b.Owner == before.Owner || b.Provider == nil {
		t.Fatalf("missing B did not get independent Holder: %+v %v", b, err)
	}
	source, _, err := first.Open(ctx, aRef, "")
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 32)
	if _, err = source.ReadAt(ctx, data, 4096); err != nil || !bytes.Equal(data, bytes.Repeat([]byte("A"), 32)) {
		t.Fatalf("%q %v", data, err)
	}
	source.Close()
	unblock()
	for {
		a, _ := store.Read(aID)
		bb, _ := store.Read(b.ID)
		if a.Complete && bb.Complete {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if err = store.MarkDeleting(aID, false); err != nil {
		t.Fatal(err)
	}
	for {
		err = store.ExecuteDeletion(ctx, aID)
		if !errors.Is(err, holder.ErrInUse) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	opts.Refs = refs[:1]
	if _, err = storage.NewLiveOwner(ctx, opts); !errors.Is(err, holder.ErrDeleted) {
		t.Fatalf("automatic resurrection: %v", err)
	}
	fresh, _ := resource.NewClientID()
	tasks, upstream, err := storage.HolderLiveTasks(ctx, opts.Directory, fresh, "local", input, refs[:1], nil)
	if err != nil {
		t.Fatal(err)
	}
	defer upstream.Close()
	if _, err = holder.NewRuntime(store, fresh, tasks, false); !errors.Is(err, holder.ErrDeleted) {
		t.Fatalf("implicit claim accepted tombstone: %v", err)
	}
	runtime, err := holder.NewRuntime(store, fresh, tasks, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = runtime.PrepareListener(); err != nil {
		t.Fatal(err)
	}
	if err = runtime.PublishProvider(); err != nil {
		t.Fatal(err)
	}
	if err = runtime.Run(); err != nil {
		t.Fatal(err)
	}
	after, err := store.Read(aID)
	if err != nil || !after.Complete || after.Deleting || after.Owner != fresh {
		t.Fatalf("explicit recreation failed: %+v %v", after, err)
	}
	if err = store.Update(aID, before.Owner, func(r *holder.Record) error { r.Error = "late"; return nil }); !errors.Is(err, holder.ErrStale) {
		t.Fatal(err)
	}
}

func TestCompletedLegacyLiveCoexistsWithHolderRecords(t *testing.T) {
	ctx := t.Context()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	directory := t.TempDir()
	private := filepath.Join(directory, ".live")
	if err = os.WriteFile(filepath.Join(directory, ".memory-readers.lock"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.Mkdir(private, 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(private, "owner.lock"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	ref, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/legacy"})
	payload := bytes.Repeat([]byte{0x71}, 4096)
	source, _ := sparse.NewSource(bytes.NewReader(payload), uint64(len(payload)), nil)
	m := live.Metadata{Ref: ref.String(), Role: "overlay", Entry: "overlay", Size: source.Size(), PayloadSize: source.Size()}
	received, local, err := storage.ReceiveLive(ctx, private, "legacy", "local", m, source)
	if err != nil {
		t.Fatal(err)
	}
	local.Close()
	id := liveRandomID()
	legacy := liveOwnerRecord{Version: 1, Owner: "legacy-sid", Generation: "old-generation", KeyID: liveKeyID(key),
		Aliases: map[string]string{"old": id}, Bindings: map[string]*liveBinding{id: {ID: id, Scope: strings.Repeat("a", 64)}},
		Entries: map[string]*liveEntryRecord{liveObjectKey(id, ref): {Binding: id, Input: ref.String(), Source: "old", Metadata: m, Received: &received}}}
	if err = writeLiveMetadata(private, "bindings.json", legacy); err != nil {
		t.Fatal(err)
	}
	for _, mixed := range []bool{false, true} {
		if mixed {
			records, err := holder.NewStore(directory)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = records.Sandbox("legacy-sid"); err != nil {
				t.Fatal(err)
			}
			if _, err = records.Binding("new", "tcp:127.0.0.1:1", liveKeyID(key), true); err != nil {
				t.Fatal(err)
			}
		}
		owner, err := storage.OpenLiveCheckpoint(ctx, directory)
		if err != nil {
			t.Fatal(err)
		}
		scoped := ref
		scoped.Source = "old"
		if err = owner.Declare(scoped, ""); err != nil {
			t.Fatal("legacy cold declaration:", err)
		}
		opened, _, err := owner.Open(ctx, scoped, "")
		if err != nil {
			t.Fatal(err)
		}
		data := make([]byte, len(payload))
		if _, err = opened.ReadAt(ctx, data, 0); err != nil || !bytes.Equal(data, payload) {
			t.Fatalf("legacy read changed: %v", err)
		}
		opened.Close()
		needed, err := storage.WithLiveOwner(owner).RequiredLiveSources(ctx, []string{scoped.String()})
		if err != nil || len(needed) != 0 {
			t.Fatalf("completed legacy still requires upstream: %v %v", needed, err)
		}
		owner.Close()
		record, err := readLiveOwnerRecord(directory)
		if err != nil || record.Generation != "old-generation" {
			t.Fatalf("legacy import generation changed: %+v %v", record, err)
		}
	}
	keep := map[string]map[string]bool{directory: {liveObjectKey(id, ref): true}}
	if err = storage.cleanupLiveCheckpoint(ctx, directory, "legacy-sid", keep); err != nil {
		t.Fatal(err)
	}
	owner, err := storage.OpenLiveCheckpoint(ctx, directory)
	if err != nil {
		t.Fatal(err)
	}
	opened, _, err := owner.Open(ctx, ref, "old")
	if err != nil {
		t.Fatal(err)
	}
	opened.Close()
	owner.Close()
	if err = storage.cleanupLiveCheckpoint(ctx, directory, "legacy-sid", nil); err != nil {
		t.Fatal(err)
	}
	legacy, err = readLegacyLiveOwnerRecord(directory)
	if err != nil || !legacy.Entries[liveObjectKey(id, ref)].Released {
		t.Fatalf("legacy GC skipped mixed directory: %+v %v", legacy, err)
	}
}

func TestLiveFDInventoryRejectedBeforeProtocolBytes(t *testing.T) {
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	file := os.NewFile(uintptr(pair[0]), "source")
	defer file.Close()
	peer := os.NewFile(uintptr(pair[1]), "peer")
	defer peer.Close()
	conn, err := net.FileConn(peer)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	duplicate, err := unix.Dup(pair[0])
	if err != nil {
		t.Fatal(err)
	}
	second := os.NewFile(uintptr(duplicate), "alias")
	defer second.Close()
	a, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/a"})
	a.Source = "a"
	b, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/b"})
	b.Source = "b"
	root, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "snapshot/root"})
	root.Source = "a"
	storage, err := NewProcessStorageWithCustomerKey(nil, func() ([32]byte, error) { return [32]byte{1}, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	for _, missing := range []bool{true, false} {
		opts := LiveOptions{Directory: t.TempDir(), Owner: "fd-review", Mode: "local", EnableCheckpoint: true,
			Inputs: []live.Input{{Source: "a", Endpoint: live.Endpoint{Network: "fd", FD: pair[0]}}},
			Refs:   []string{a.String()}, Files: map[int]*os.File{pair[0]: file, duplicate: second}}
		if missing {
			opts.RequiredRefs = []string{root.String()}
		} else {
			opts.Inputs = append(opts.Inputs, live.Input{Source: "b", Endpoint: live.Endpoint{Network: "fd", FD: duplicate}})
			opts.Refs = append(opts.Refs, b.String())
		}
		if _, err = storage.NewLiveOwner(t.Context(), opts); err == nil {
			t.Fatal("incomplete or duplicate FD inventory accepted")
		}
		conn.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
		var data [1]byte
		n, err := conn.Read(data[:])
		var timeout net.Error
		if n != 0 || !errors.As(err, &timeout) || !timeout.Timeout() {
			t.Fatalf("protocol bytes consumed before validation: %d %v", n, err)
		}
	}
}

func TestDisconnectedFDReplacedWithSameBindingAndUnreadRange(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	ref, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/reconnect"})
	payload := bytes.Repeat([]byte{0x62}, 4*4096)
	raw, _ := sparse.NewSource(bytes.NewReader(payload), uint64(len(payload)), nil)
	server, err := live.NewServer(key, map[string]live.OpenArtifact{ref.String(): func(context.Context) (*live.Artifact, error) {
		return &live.Artifact{Metadata: live.Metadata{Ref: ref.String(), Role: "overlay", Entry: "overlay", Size: raw.Size(), PayloadSize: raw.Size()}, Source: raw, Close: func() error { return nil }}, nil
	}}, 2)
	if err != nil {
		t.Fatal(err)
	}
	connection := func() (*os.File, net.Conn) {
		pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
		if err != nil {
			t.Fatal(err)
		}
		file := os.NewFile(uintptr(pair[0]), "source")
		t.Cleanup(func() { file.Close() })
		peer := os.NewFile(uintptr(pair[1]), "server")
		conn, err := net.FileConn(peer)
		peer.Close()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		go server.ServeConn(ctx, conn)
		return file, conn
	}
	first, upstream := connection()
	input := live.Input{Endpoint: live.Endpoint{Network: "fd", FD: int(first.Fd())}}
	directory := t.TempDir()
	store, err := holder.NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.Sandbox("fd-reconnect"); err != nil {
		t.Fatal(err)
	}
	binding, err := store.Binding("", "fd", liveKeyID(key), true)
	if err != nil {
		t.Fatal(err)
	}
	setup := &LiveOwner{directory: filepath.Join(directory, ".holder"), record: liveOwnerRecord{Aliases: map[string]string{"": binding.ID}}}
	unblock := blockLiveHolderWrites(t, setup, ref.String())
	owner, err := storage.NewLiveOwner(ctx, LiveOptions{Directory: directory, Owner: "fd-reconnect", Mode: "local", EnableCheckpoint: true, Inputs: []live.Input{input}, Refs: []string{ref.String()}, Files: map[int]*os.File{int(first.Fd()): first}})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	defer cleanupLiveHolder(t, owner)
	source, _, err := owner.Open(ctx, ref, "")
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 32)
	if _, err = source.ReadAt(ctx, data, 0); err != nil {
		t.Fatal(err)
	}
	source.Close()
	before, err := store.Read(liveObjectKey(binding.ID, ref))
	if err != nil {
		t.Fatal(err)
	}
	upstream.Close()
	// A closed one-shot stream cannot be redialed inside this Holder. It must
	// release creation rights even when a filesystem error blocks localization.
	if err = owner.processes[0].WaitExit(ctx); err == nil || ctx.Err() != nil {
		t.Fatalf("exhausted FD writer did not terminate: %v", err)
	}
	replacement, _ := connection()
	endpoint := live.Endpoint{Network: "fd", FD: int(replacement.Fd())}
	if err = owner.Reconnect(ctx, []LiveReconnect{{Source: "", BindingID: binding.ID, Endpoint: endpoint, File: replacement}}); err != nil {
		t.Fatal(err)
	}
	source, _, err = owner.Open(ctx, ref, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = source.ReadAt(ctx, data, 3*4096); err != nil || !bytes.Equal(data, bytes.Repeat([]byte{0x62}, 32)) {
		t.Fatalf("replacement did not supply previously unread bytes: %x %v", data, err)
	}
	source.Close()
	after, err := store.Read(before.ID)
	if err != nil || after.Owner == before.Owner || after.Origin.Binding != before.Origin.Binding || after.Origin.Scope != before.Origin.Scope {
		t.Fatalf("replacement identity mismatch: %+v %v", after, err)
	}
	unblock()
	if err = owner.processes[len(owner.processes)-1].WaitExit(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointLiveAccessPlainDirectory(t *testing.T) {
	storage := new(ProcessStorage)
	for _, tc := range []struct {
		name string
		mode os.FileMode
	}{
		{"private", 0700},
		{"group-writable", 0775},
		{"read-only", 0555},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Chmod(dir, tc.mode); err != nil {
				t.Fatal(err)
			}
			view, closer, err := storage.OpenCheckpointLiveAccess(t.Context(), dir)
			if err != nil {
				t.Fatal(err)
			}
			if view != storage || closer != nil {
				t.Fatal("plain directory unexpectedly acquired Live access")
			}
			if _, err := os.Lstat(filepath.Join(dir, ".holder")); !os.IsNotExist(err) {
				t.Fatalf("probing a plain directory created Holder state: %v", err)
			}
		})
	}
}

func TestCheckpointLiveAccessRejectsSharedCheckpointDirectory(t *testing.T) {
	for _, marker := range []string{".holder", ".live"} {
		t.Run(marker, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Mkdir(filepath.Join(dir, marker), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(dir, 0775); err != nil {
				t.Fatal(err)
			}
			if _, _, err := new(ProcessStorage).OpenCheckpointLiveAccess(t.Context(), dir); err == nil {
				t.Fatal("accepted checkpoint metadata in a group-writable directory")
			}
		})
	}
}
