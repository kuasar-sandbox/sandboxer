package artifact

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
	"golang.org/x/sys/unix"
)

func TestUnifiedCheckpointHistoryBoundsCarrierFDs(t *testing.T) {
	const childEnv = "KUASAR_UNIFIED_POOL_LIMIT_CHILD"
	mode := os.Getenv(childEnv)
	if mode == "" {
		for _, mode := range []string{"local", "encrypted", "bundle"} {
			t.Run(mode, func(t *testing.T) {
				cmd := exec.Command(os.Args[0], "-test.run=^TestUnifiedCheckpointHistoryBoundsCarrierFDs$", "-test.v")
				cmd.Env = append(os.Environ(), childEnv+"="+mode)
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("constrained child: %v\n%s", err, out)
				}
			})
		}
		return
	}
	ctx := context.Background()
	const layers = 40
	const size = layers * 4096
	directory := t.TempDir()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	if mode == "encrypted" {
		cfg.Crypto.Local = manifestcrypto.LocalRequired
	}
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	var codec *manifestcrypto.TarStreamCodec
	if mode == "encrypted" {
		codec, err = manifestcrypto.NewTarStreamCodec(key)
		if err != nil {
			t.Fatal(err)
		}
	}
	m, err := memory.Create("unified-pool", size)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	for i := 0; i < layers; i++ {
		copy(m.Bytes()[i*4096:(i+1)*4096], bytes.Repeat([]byte{byte(i + 1)}, 4096))
	}
	fd, err := memorycheckpoint.ReadOnlyMemfd(m.FD())
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()
	store, err := holder.NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	eRef := "manifest://" + strings.Repeat("e", 64)
	var rootRef, rootPath string
	for i := 0; i < layers; i++ {
		id := fmt.Sprintf("layer-%d", i)
		var sink snapshot.ArtifactSink
		if mode == "bundle" {
			admission, err := cfg.WriteAdmission(ctx)
			if err != nil {
				t.Fatal(err)
			}
			sink, err = snapshot.NewCheckpointBundleSink(directory, id, cfg, func() ([32]byte, error) { return key, nil }, admission, nil)
			if err != nil {
				t.Fatal(err)
			}
		} else if codec != nil {
			sink = snapshot.NewFileSink(directory, id, codec, true, nil)
		} else {
			sink = snapshot.NewFileSink(directory, id, nil, false, nil)
		}
		bits := make([]byte, (layers+7)/8)
		bits[i/8] = 1 << uint(i%8)
		view := &memory.CaptureView{Size: size, Materialized: bits, Dirty: bits, Released: make([]byte, len(bits))}
		encoded, err := memorycheckpoint.EncodeMap(view)
		if err != nil {
			t.Fatal(err)
		}
		mapRef, _, err := sink.AbsorbImageSource(ctx, sparse.Dense(bytes.NewReader(encoded), uint64(len(encoded))))
		if err != nil {
			t.Fatal(err)
		}
		payload, _, err := snapshot.CaptureMemory(bytes.NewReader(m.Bytes()), view, false)
		if err != nil {
			t.Fatal(err)
		}
		payloadRef, _, err := sink.AbsorbImageSource(ctx, payload)
		if err != nil {
			t.Fatal(err)
		}
		d := memorycheckpoint.Descriptor{Version: memorycheckpoint.Version, MemoryID: id, CheckpointID: id, Size: size, MapRef: mapRef}
		if rootRef != "" {
			d.Parents = []string{rootRef}
		}
		cfgBytes, err := snapshot.MarshalConfig(&snapshot.Config{Version: 1, SandboxRef: eRef})
		if err != nil {
			t.Fatal(err)
		}
		source, err := snapshotfile.BuildLocalSource([]byte("{}"), []byte("{}"), cfgBytes, memorycheckpoint.Descriptor{Version: memorycheckpoint.ObjectVersion, MemoryID: id})
		if err != nil {
			t.Fatal(err)
		}
		rootRef, rootPath, err = sink.AbsorbSnapshot(ctx, source)
		if err != nil {
			t.Fatal(err)
		}
		owner, err := resource.NewClientID()
		if err != nil {
			t.Fatal(err)
		}
		if err := memorycheckpoint.CommitObject(directory, owner, d, fd, rootRef, eRef); err != nil {
			t.Fatal(err)
		}
		if err := store.Commit(id, owner, holder.Completion{Ref: payloadRef}); err != nil {
			t.Fatal(err)
		}
		if err := sink.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := fd.Close(); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}

	// Object guards legitimately use per-object locks. The physical carrier budget
	// is independent of depth: two guards per layer, eight pooled FDs and headroom.
	existing, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	var limit unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &limit); err != nil {
		t.Fatal(err)
	}
	limit.Cur = uint64(len(existing) + 2*layers + checkpointFileSlots + 12)
	if err := unix.Setrlimit(unix.RLIMIT_NOFILE, &limit); err != nil {
		t.Fatal(err)
	}
	root := openLocalFixture(t, memoryCheckpointFixture{directory: directory, path: rootPath, ref: rootRef, storage: storage})
	defer root.Close()
	countCarriers := func() int {
		entries, err := os.ReadDir("/proc/self/fd")
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for _, e := range entries {
			path, err := os.Readlink("/proc/self/fd/" + e.Name())
			if err == nil && filepath.Dir(path) == directory {
				switch filepath.Ext(path) {
				case ".image", ".snapshot", ".bundle":
					count++
				}
			}
		}
		return count
	}
	// Both directions require reopening evicted carriers throughout the history.
	for _, reverse := range []bool{false, true, false} {
		for j := 0; j < layers; j++ {
			i := j
			if reverse {
				i = layers - j - 1
			}
			data := make([]byte, 4096)
			if _, err := root.Memory.ReadAt(ctx, data, uint64(i*4096)); err != nil || !bytes.Equal(data, bytes.Repeat([]byte{byte(i + 1)}, 4096)) {
				t.Fatalf("layer %d: %v", i, err)
			}
		}
		if n := countCarriers(); n > checkpointFileSlots+1 {
			t.Fatalf("retained %d physical carriers for %d layers", n, layers)
		}
	}
	for i := 0; i < layers; i++ {
		if err := store.MarkDeleting(fmt.Sprintf("layer-%d", i), false); !errors.Is(err, holder.ErrInUse) {
			t.Fatalf("pooled object lost deletion protection: %v", err)
		}
	}
	if err := root.Close(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < layers; i++ {
		if err := store.MarkDeleting(fmt.Sprintf("layer-%d", i), false); err != nil {
			t.Fatalf("object guard leaked after graph close: %v", err)
		}
	}
	if n := countCarriers(); n != 0 {
		t.Fatalf("leaked %d carriers after close", n)
	}
}
