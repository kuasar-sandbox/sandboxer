package artifact

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"golang.org/x/sys/unix"
)

func reconnectTestEndpoint(t *testing.T, ctx context.Context, server *live.Server, network string) (live.Endpoint, *os.File) {
	t.Helper()
	if network == "fd" {
		pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
		if err != nil {
			t.Fatal(err)
		}
		file := os.NewFile(uintptr(pair[0]), "replacement-source")
		peer := os.NewFile(uintptr(pair[1]), "replacement-peer")
		conn, err := net.FileConn(peer)
		peer.Close()
		if err != nil {
			file.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() { file.Close(); conn.Close() })
		go server.ServeConn(ctx, conn)
		return live.Endpoint{Network: "fd", FD: int(file.Fd())}, file
	}
	address := "127.0.0.1:0"
	if network == "unix" {
		directory, err := os.MkdirTemp("", "live-reconnect-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.RemoveAll(directory) })
		address = filepath.Join(directory, "source.sock")
	}
	listener, err := net.Listen(network, address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go server.ServeConn(ctx, conn)
		}
	}()
	scheme := network
	if scheme == "unix" {
		scheme = "uds"
	}
	endpoint, err := live.ParseEndpoint(scheme + ":" + listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return endpoint, nil
}

func TestLiveReconnectUsesAuthenticatedBindingAcrossEndpoints(t *testing.T) {
	for _, alias := range []string{"", "source"} {
		for _, change := range []struct {
			from, to   string
			wrongScope bool
		}{
			{"tcp", "tcp", false},
			{"unix", "unix", false},
			{"tcp", "fd", false},
			{"fd", "tcp", false},
			{"tcp", "tcp", true},
		} {
			name := alias + "/" + change.from + "-to-" + change.to
			if change.wrongScope {
				name += "-wrong-scope"
			}
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				cfg, key := sourceBundleConfig(manifestcrypto.LocalOff)
				storage, err := NewProcessStorageWithCustomerKey(cfg, func() ([32]byte, error) { return key, nil })
				if err != nil {
					t.Fatal(err)
				}
				defer storage.Close()
				ref, err := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/reconnect-endpoint"})
				if err != nil {
					t.Fatal(err)
				}
				ref.Source = alias
				service := ref.Service().String()
				payload := bytes.Repeat([]byte{0x71}, 4*4096)
				open := func(context.Context) (*live.Artifact, error) {
					raw, err := sparse.NewSource(bytes.NewReader(payload), uint64(len(payload)), nil)
					if err != nil {
						return nil, err
					}
					return &live.Artifact{Metadata: live.Metadata{Ref: service, Role: "overlay", Entry: "overlay", Size: raw.Size(), PayloadSize: raw.Size()}, Source: raw, Close: func() error { return nil }}, nil
				}
				server, err := live.NewServer(key, map[string]live.OpenArtifact{service: open}, 2)
				if err != nil {
					t.Fatal(err)
				}
				first, firstFile := reconnectTestEndpoint(t, ctx, server, change.from)
				directory := t.TempDir()
				store, err := holder.NewStore(directory)
				if err != nil {
					t.Fatal(err)
				}
				endpointIdentity := first.String()
				if first.Network == "fd" {
					endpointIdentity = "fd"
				}
				binding, err := store.Binding(alias, endpointIdentity, liveKeyID(key), true)
				if err != nil {
					t.Fatal(err)
				}
				setup := &LiveOwner{directory: filepath.Join(directory, ".holder"), record: liveOwnerRecord{Aliases: map[string]string{alias: binding.ID}}}
				unblock := blockLiveHolderWrites(t, setup, ref.String())
				owner, err := storage.NewLiveOwner(ctx, LiveOptions{
					Directory: directory, Owner: "reconnect-endpoint", Mode: "local", EnableCheckpoint: true,
					Inputs: []live.Input{{Source: alias, Endpoint: first}}, Refs: []string{ref.String()},
					Files: map[int]*os.File{first.FD: firstFile},
				})
				if err != nil {
					t.Fatal(err)
				}
				defer owner.Close()
				defer cleanupLiveHolder(t, owner)
				source, _, err := owner.Open(ctx, ref, alias)
				if err != nil {
					t.Fatal(err)
				}
				data := make([]byte, 32)
				_, err = source.ReadAt(ctx, data, 0)
				source.Close()
				if err != nil {
					t.Fatal(err)
				}
				before, err := store.Read(liveObjectKey(binding.ID, ref))
				if err != nil || before.Origin.Scope == "" || before.Complete {
					t.Fatalf("original transfer did not retain authenticated pending data: %+v %v", before, err)
				}
				var replacementOpens atomic.Int64
				replacementServer := server
				if change.wrongScope {
					extra, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/unrelated"})
					counted := func(ctx context.Context) (*live.Artifact, error) { replacementOpens.Add(1); return open(ctx) }
					replacementServer, err = live.NewServer(key, map[string]live.OpenArtifact{service: counted, extra.String(): counted}, 2)
					if err != nil {
						t.Fatal(err)
					}
				}
				replacement, file := reconnectTestEndpoint(t, ctx, replacementServer, change.to)
				request := LiveReconnect{Source: alias, BindingID: binding.ID, Endpoint: replacement, File: file}
				if err = owner.Reconnect(ctx, []LiveReconnect{request}); !errors.Is(err, holder.ErrInUse) {
					t.Fatalf("replaced a live writer: %v", err)
				}
				wrong := request
				wrong.BindingID, err = resource.NewClientID()
				if err != nil {
					t.Fatal(err)
				}
				if err = owner.Reconnect(ctx, []LiveReconnect{wrong}); err == nil || len(owner.processes) != 1 {
					t.Fatalf("accepted a different binding: %v", err)
				}
				process, err := os.FindProcess(owner.processes[0].PID())
				if err != nil {
					t.Fatal(err)
				}
				if err = process.Kill(); err != nil {
					t.Fatal(err)
				}
				if err = owner.processes[0].WaitExit(ctx); err == nil || ctx.Err() != nil {
					t.Fatalf("original Holder did not exit: %v", err)
				}
				err = owner.Reconnect(ctx, []LiveReconnect{request})
				if len(owner.processes) != 2 {
					t.Fatalf("replacement rejected before authentication: %v", err)
				}
				if change.wrongScope {
					if exitErr := owner.processes[1].WaitExit(ctx); exitErr == nil || ctx.Err() != nil {
						t.Fatalf("changed-scope Holder did not fail: reconnect=%v exit=%v", err, exitErr)
					}
					after, readErr := store.Read(before.ID)
					current, bindingErr := store.Binding(alias, endpointIdentity, liveKeyID(key), false)
					if readErr != nil || bindingErr != nil || after.Complete || after.Origin.Scope != before.Origin.Scope || current.Scope != before.Origin.Scope || replacementOpens.Load() != 0 {
						t.Fatalf("replacement bypassed scope authentication: %+v %+v opens=%d read=%v binding=%v", after, current, replacementOpens.Load(), readErr, bindingErr)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				source, _, err = owner.Open(ctx, ref, alias)
				if err != nil {
					t.Fatal(err)
				}
				_, err = source.ReadAt(ctx, data, 3*4096)
				source.Close()
				if err != nil || !bytes.Equal(data, payload[3*4096:3*4096+len(data)]) {
					t.Fatalf("replacement did not supply unread data: %x %v", data, err)
				}
				after, err := store.Read(before.ID)
				current, bindingErr := store.Binding(alias, endpointIdentity, liveKeyID(key), false)
				if err != nil || bindingErr != nil || after.Owner == before.Owner || after.Origin.Binding != before.Origin.Binding || after.Origin.Scope != before.Origin.Scope || current.ID != binding.ID || current.Endpoint != endpointIdentity {
					t.Fatalf("replacement changed the binding: %+v %+v %v %v", after, current, err, bindingErr)
				}
				unblock()
				if err = owner.processes[1].WaitExit(ctx); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
