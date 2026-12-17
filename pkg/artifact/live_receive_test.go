package artifact

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

type liveReceiveCounted struct {
	sparse.Source
	reads, bytes uint64
}

func (s *liveReceiveCounted) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	s.reads++
	n, err := s.Source.ReadAt(ctx, b, off)
	s.bytes += uint64(n)
	return n, err
}

type liveZeroSource struct{ sparse.Source }

func (s liveZeroSource) RunAt(off, limit uint64) (sparse.Run, error) {
	run, err := s.Source.RunAt(off, limit)
	if err != nil {
		return nil, err
	}
	if off < 4096 {
		return liveTestRun{off, min(run.End(), 4096), run.Kind(), s.Source}, nil
	}
	if off < 8192 {
		return liveTestRun{off, min(run.End(), 8192), sparse.Zero, s.Source}, nil
	}
	return run, nil
}

type liveTestRun struct {
	start, end uint64
	kind       sparse.RunKind
	source     sparse.Source
}

func (r liveTestRun) Offset() uint64       { return r.start }
func (r liveTestRun) End() uint64          { return r.end }
func (r liveTestRun) Kind() sparse.RunKind { return r.kind }
func (r liveTestRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if r.kind != sparse.Data {
		clear(b)
		return len(b), nil
	}
	return r.source.ReadAt(ctx, b, r.start+off)
}

func liveReceiveSnapshot(t *testing.T) sparse.Source {
	t.Helper()
	body := bytes.Repeat([]byte{7}, 16384)
	clear(body[4096:12288])
	memory, err := sparse.NewSource(bytes.NewReader(body), 16384, []sparse.Extent{{Offset: 8192, Size: 4096}})
	if err != nil {
		t.Fatal(err)
	}
	config, _ := snapshot.MarshalConfig(&snapshot.Config{Version: snapshot.SnapshotConfigVersion, SandboxRef: "manifest://" + strings.Repeat("a", 64)})
	source, err := snapshotfile.BuildSource(liveZeroSource{memory}, []byte("{}"), []byte("{}"), config)
	if err != nil {
		t.Fatal(err)
	}
	return source
}

func TestLiveReceiveBothCarriersUseSamePassLogicalIdentity(t *testing.T) {
	ctx := context.Background()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	source := liveReceiveSnapshot(t)
	_, expected, err := tarstream.WriteTo(ctx, io.Discard, "snapshot", source)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"local", "bundle"} {
		for _, constraint := range []string{"", "digest", "hmac"} {
			t.Run(mode+"/"+constraint, func(t *testing.T) {
				ref, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "S/frozen"})
				ref.DigestScheme = constraint
				if constraint != "" {
					ref.Digest = expected
				}
				if constraint == "hmac" {
					digest, _ := hex.DecodeString(expected)
					h := hmac.New(sha256.New, key[:])
					h.Write(digest)
					ref.Digest = hex.EncodeToString(h.Sum(nil))
				}
				meta := live.Metadata{Ref: ref.String(), Role: "S", Entry: "snapshot", Size: source.Size(), PayloadSize: 16384}
				counted := &liveReceiveCounted{Source: source}
				received, local, err := storage.ReceiveLive(ctx, t.TempDir(), "receiver", mode, meta, counted)
				if err != nil {
					t.Fatal(err)
				}
				defer local.Close()
				if counted.bytes > source.Size() || counted.bytes < source.Size()-8192 {
					t.Fatalf("receive performed extra reads: read=%d size=%d", counted.bytes, source.Size())
				}
				if constraint != "" || mode == "local" {
					if received.Digest != expected {
						t.Fatalf("logical D differs: %s != %s", received.Digest, expected)
					}
				} else if received.Digest != "" {
					t.Fatal("unconstrained Bundle added a logical digest pass")
				}
				if err := VerifyLiveReuse(received, ref, key); err != nil {
					t.Fatal(err)
				}
				before := counted.bytes
				want := ref
				want.DigestScheme, want.Digest = "digest", expected
				err = VerifyLiveReuse(received, want, key)
				if mode == "bundle" && constraint == "" {
					if err == nil {
						t.Fatal("missing local evidence was accepted")
					}
				} else if err != nil {
					t.Fatal(err)
				}
				if counted.bytes != before {
					t.Fatal("reuse proof read the original source")
				}
				body, err := readPublishSource(ctx, local)
				if err != nil {
					t.Fatal(err)
				}
				if body[0] != 7 || body[4096] != 0 || body[8192] != 0 || body[12288] != 7 {
					t.Fatal("logical bytes changed")
				}
				run, err := local.RunAt(8192, 4096)
				if err != nil || run.Kind() != sparse.Hole {
					t.Fatal("Hole became present", err)
				}
				run, err = local.RunAt(4096, 4096)
				if err != nil || run.Kind() == sparse.Hole {
					t.Fatal("present zero became Hole", err)
				}
			})
		}
	}
}

func TestLiveReceiveIntegrityFailureDoesNotCommitCarrier(t *testing.T) {
	ctx := context.Background()
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	for _, mode := range []string{"local", "bundle"} {
		t.Run(mode, func(t *testing.T) {
			source := liveReceiveSnapshot(t)
			ref, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "S/mismatch"})
			ref.DigestScheme, ref.Digest = "digest", strings.Repeat("0", 64)
			dir := t.TempDir()
			_, local, err := storage.ReceiveLive(ctx, dir, "receiver", mode, live.Metadata{Ref: ref.String(), Role: "S", Entry: "snapshot", Size: source.Size(), PayloadSize: 16384}, source)
			if err == nil || local != nil || !strings.Contains(err.Error(), "INTEGRITY") {
				t.Fatal("bad input became local", err)
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 0 {
				t.Fatal("failed receiver committed or leaked a carrier", entries, err)
			}
		})
	}
}

// A sector read can leave the first unknown byte 512 bytes into a presence
// page. It must not split a logical Hole at the end of a capture batch.
func TestLiveReceiveAfterSectorProbe(t *testing.T) {
	const size = 2 << 30
	raw, err := sparse.NewSource(bytes.NewReader(nil), size, []sparse.Extent{{Size: size}})
	if err != nil {
		t.Fatal(err)
	}
	cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
	storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	_, digest, err := tarstream.WriteTo(t.Context(), io.Discard, "overlay", raw)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/frozen"})
	if err != nil {
		t.Fatal(err)
	}
	ref.DigestScheme, ref.Digest = "digest", digest
	meta := live.Metadata{Ref: ref.String(), Role: "overlay", Entry: "overlay", Size: size, PayloadSize: size}
	server, err := live.NewServer(key, map[string]live.OpenArtifact{meta.Ref: func(context.Context) (*live.Artifact, error) {
		return &live.Artifact{Metadata: meta, Source: raw, Close: func() error { return nil }}, nil
	}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"local", "bundle"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			a, b := net.Pipe()
			go server.ServeConn(ctx, b)
			session, err := live.NewSession(ctx, a, key, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			remote, err := session.Open(ctx, meta.Ref, false)
			if err != nil {
				t.Fatal(err)
			}
			stable, err := live.NewSwitchingSource(meta, remote)
			if err != nil {
				t.Fatal(err)
			}
			defer stable.Close()
			if _, err := stable.RunAtContext(ctx, 0, 512); err != nil {
				t.Fatal(err)
			}
			got, local, err := storage.ReceiveLive(ctx, t.TempDir(), "receiver", mode, meta, stable)
			if err != nil {
				t.Fatal(err)
			}
			defer local.Close()
			r, err := local.RunAt(1<<30, 4096)
			if got.Digest != digest || err != nil || r.Kind() != sparse.Hole {
				t.Fatal(got.Digest, err, r)
			}
		})
	}
}
