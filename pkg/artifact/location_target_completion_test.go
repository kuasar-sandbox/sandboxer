package artifact

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"golang.org/x/sys/unix"
)

func TestLocationTargetAcceptsVerifiedFinalAfterCompletionError(t *testing.T) {
	codec, err := manifestcrypto.NewTarStreamCodec([32]byte{0x81, 0x52})
	if err != nil {
		t.Fatal(err)
	}
	for _, encrypted := range []bool{false, true} {
		for _, fault := range []string{"write", "close"} {
			name := fault
			if encrypted {
				name += "-encrypted"
			}
			t.Run(name, func(t *testing.T) {
				directory := t.TempDir()
				var targetCodec tarstream.Codec
				if encrypted {
					targetCodec = codec
				}
				target := locationTestTarget(directory, targetCodec, false)
				peer := locationTestTarget(directory, targetCodec, false)
				fs := newTrackingLocationFileSystem()
				target.fs = fs
				// Fit in the publisher's buffer so the injected write error follows
				// the complete final, including its integrity metadata.
				body := bytes.Repeat([]byte{0x35}, 32*1024)
				closes := 0
				var peerRef string
				var acceptedInfo os.FileInfo
				fs.wrapCreate = func(_ string, file locationWriteFile) locationWriteFile {
					hooked := &hookedLocationWriteFile{base: file}
					if fault == "write" {
						hooked.writeHook = func(p []byte) (int, error) {
							n, err := file.Write(p)
							return n, errors.Join(err, errInjectedLocationFailure)
						}
					}
					hooked.closeHook = func() error {
						closes++
						// A reader must retain its accepted final after the creator
						// finishes handling a late completion error.
						var err error
						peerRef, err = peer.publishTestSource(context.Background(), RoleOverlay, locationTestSource(t, body))
						if err != nil {
							t.Fatalf("peer validation: %v", err)
						}
						ref, err := manifest.ParseRef(peerRef)
						if err != nil {
							t.Fatal(err)
						}
						acceptedInfo, err = os.Stat(filepath.Join(directory, ref.Path))
						if err != nil {
							t.Fatal(err)
						}
						err = file.Close()
						if fault == "close" {
							err = errors.Join(err, errInjectedLocationFailure)
						}
						return err
					}
					return hooked
				}
				ref, err := target.publishTestSource(context.Background(), RoleOverlay, locationTestSource(t, body))
				if err != nil || ref != peerRef || ref == "" {
					t.Fatalf("verified publication ref=%q peer=%q error=%v", ref, peerRef, err)
				}
				if closes != 1 {
					t.Fatalf("writer closed %d times, want 1", closes)
				}
				acceptedRef, err := manifest.ParseRef(peerRef)
				if err != nil {
					t.Fatal(err)
				}
				path := filepath.Join(directory, acceptedRef.Path)
				info, err := os.Stat(path)
				if err != nil || !os.SameFile(acceptedInfo, info) {
					t.Fatalf("accepted final was removed or replaced: info=%v err=%v", info, err)
				}
				if err := peer.validateFinal(context.Background(), path, "overlay", uint64(len(body)), acceptedRef.DigestScheme, acceptedRef.Digest); err != nil {
					t.Fatalf("accepted final is not readable: %v", err)
				}
				ref, err = peer.publishTestSource(context.Background(), RoleOverlay, locationTestSource(t, body))
				if err != nil || ref != peerRef || fs.creates.Load() != 1 {
					t.Fatalf("accepted final was not reusable: ref=%q err=%v creates=%d", ref, err, fs.creates.Load())
				}
			})
		}
	}
}

func TestLocationTargetPreservesFinalWhenValidationIsUncertain(t *testing.T) {
	for _, fault := range []string{"cancel", "validation", "read-io", "reopen"} {
		t.Run(fault, func(t *testing.T) {
			directory := t.TempDir()
			target := locationTestTarget(directory, nil, false)
			fs := newTrackingLocationFileSystem()
			target.fs = fs
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			body := bytes.Repeat([]byte{0x46}, 32*1024)
			wantErr := errInjectedLocationFailure
			fs.wrapCreate = func(_ string, file locationWriteFile) locationWriteFile {
				return &hookedLocationWriteFile{base: file, closeHook: func() error {
					if fault == "cancel" {
						cancel()
					}
					if fault == "reopen" {
						fs.openErr = unix.EIO
					}
					return file.Close()
				}}
			}
			switch fault {
			case "cancel":
				wantErr = context.Canceled
			case "validation", "read-io":
				if fault == "read-io" {
					wantErr = unix.EIO
				}
				target.validate = func(context.Context, locationReadFile, os.FileInfo, string, uint64, string, string) error {
					return wantErr
				}
			case "reopen":
				wantErr = unix.EIO
			}
			if _, err := target.publishTestSource(ctx, RoleOverlay, locationTestSource(t, body)); !errors.Is(err, wantErr) {
				t.Fatalf("publication error=%v, want %v", err, wantErr)
			}
			entries, err := os.ReadDir(directory)
			if err != nil || len(entries) != 1 {
				t.Fatalf("uncertain final was removed: entries=%v err=%v", entries, err)
			}
			peer := locationTestTarget(directory, nil, false)
			if _, err := peer.publishTestSource(context.Background(), RoleOverlay, locationTestSource(t, body)); err != nil {
				t.Fatalf("retained final is not readable: %v", err)
			}
		})
	}
}
