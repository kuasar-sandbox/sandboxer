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
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
)

func TestLiveHolderPreservesExplicitLocalEncryption(t *testing.T) {
	for _, noConfig := range []bool{false, true} {
		for _, required := range []bool{false, true} {
			name := map[bool]string{false: "manifest-off", true: "no-manifest"}[noConfig] + "/" + map[bool]string{false: "auto", true: "required"}[required]
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
				if noConfig {
					cfg = nil
				}
				codec, err := manifestcrypto.NewTarStreamCodec(key)
				if err != nil {
					t.Fatal(err)
				}
				storage, err := NewProcessStorageWithLocalAccess(cfg, func() ([32]byte, error) { return key, nil }, codec, required)
				if err != nil {
					t.Fatal(err)
				}
				defer storage.Close()
				ref, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/encrypted"})
				payload := bytes.Repeat([]byte("private"), 4096)
				source := sparse.Dense(bytes.NewReader(payload), uint64(len(payload)))
				server, err := live.NewServer(key, map[string]live.OpenArtifact{ref.String(): func(context.Context) (*live.Artifact, error) {
					return &live.Artifact{Metadata: live.Metadata{Ref: ref.String(), Role: "overlay", Entry: "overlay", Size: source.Size(), PayloadSize: source.Size()}, Source: source, Close: func() error { return nil }}, nil
				}}, 1)
				if err != nil {
					t.Fatal(err)
				}
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				defer listener.Close()
				go func() {
					conn, err := listener.Accept()
					if err == nil {
						server.ServeConn(ctx, conn)
					}
				}()
				endpoint, _ := live.ParseEndpoint("tcp:" + listener.Addr().String())
				directory := t.TempDir()
				owner, err := storage.NewLiveOwner(ctx, LiveOptions{Directory: directory, Owner: "encrypted-sdk", Mode: "local", EnableCheckpoint: true, Inputs: []live.Input{{Endpoint: endpoint}}, Refs: []string{ref.String()}})
				if err != nil {
					t.Fatal(err)
				}
				defer owner.Close()
				defer cleanupLiveHolder(t, owner)
				if err = owner.Wait(ctx); err != nil {
					t.Fatal(err)
				}
				if err = owner.refresh(); err != nil {
					t.Fatal(err)
				}
				if len(owner.record.Entries) != 1 {
					t.Fatalf("unexpected inventory: %d", len(owner.record.Entries))
				}
				for _, entry := range owner.record.Entries {
					if entry.Received == nil {
						t.Fatal("localization did not complete")
					}
					localRef, err := manifest.ParseRef(entry.Received.LocalRef)
					if err != nil {
						t.Fatal(err)
					}
					path := filepath.Join(directory, localRef.Path)
					// Dropping the codec must never expose a readable plaintext artifact.
					// Inspect the envelope independently of its HMAC ref constraint.
					plainRef := localRef
					plainRef.DigestScheme, plainRef.Digest = "", ""
					plain, err := OpenFile(ctx, path, plainRef, cfg, func() ([32]byte, error) { return key, nil }, nil, nil, false)
					if plain != nil {
						plain.Close()
					}
					if !errors.Is(err, tarstream.ErrCodecRequired) {
						t.Fatalf("holder did not encrypt local output: %v", err)
					}
					opened, err := storage.OpenFile(ctx, path, localRef)
					if err != nil {
						t.Fatal(err)
					}
					got := make([]byte, len(payload))
					_, err = opened.ReadAt(ctx, got, 0)
					opened.Close()
					if err != nil || !bytes.Equal(got, payload) {
						t.Fatalf("encrypted local read: %v", err)
					}
				}
			})
		}
	}
}

type unlaunchableLocalCodec struct{ tarstream.Codec }

func TestLiveHolderRejectsUnlaunchableCodecBeforeFDTransfer(t *testing.T) {
	key := [32]byte{1}
	standard, _ := manifestcrypto.NewTarStreamCodec(key)
	wrong, _ := manifestcrypto.NewTarStreamCodec([32]byte{2})
	var typedNil *manifestcrypto.TarStreamCodec
	for _, tc := range []struct {
		name     string
		codec    tarstream.Codec
		keyError bool
		want     string
	}{
		{name: "custom", codec: unlaunchableLocalCodec{standard}, want: "cannot be reconstructed"},
		{name: "typed-nil", codec: typedNil, want: "cannot be reconstructed"},
		{name: "wrong-key", codec: wrong, want: "does not match"},
		{name: "key-error-auto", codec: standard, keyError: true, want: "unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage, err := NewProcessStorageWithLocalAccess(nil, func() ([32]byte, error) {
				if tc.keyError {
					return [32]byte{}, errors.New("unavailable")
				}
				return key, nil
			}, tc.codec, false)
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
			conn, err := net.FileConn(peer)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			ref, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/preflight"})
			directory := t.TempDir()
			owner, err := storage.NewLiveOwner(t.Context(), LiveOptions{Directory: directory, Owner: "sdk", EnableCheckpoint: true, Inputs: []live.Input{{Endpoint: live.Endpoint{Network: "fd", FD: pair[0]}}}, Files: map[int]*os.File{pair[0]: file}, Refs: []string{ref.String()}})
			if owner != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("unsupported codec accepted: %v %v", owner, err)
			}
			conn.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
			var b [1]byte
			n, err := conn.Read(b[:])
			var timeout net.Error
			if n != 0 || !errors.As(err, &timeout) || !timeout.Timeout() {
				t.Fatalf("FD consumed before rejection: %d %v", n, err)
			}
			entries, err := os.ReadDir(directory)
			if err != nil || len(entries) != 0 {
				t.Fatalf("rejected launch published state: %v %v", entries, err)
			}
		})
	}
}
