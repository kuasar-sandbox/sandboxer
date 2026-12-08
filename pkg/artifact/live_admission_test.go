package artifact

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"golang.org/x/net/http2"
)

func TestOwnerRecordGraphLimit(t *testing.T) {
	record := liveOwnerRecord{Version: 1, Owner: "audit", Generation: "generation", KeyID: strings.Repeat("a", 64), Aliases: map[string]string{"": "binding"}, Bindings: map[string]*liveBinding{"binding": {ID: "binding", Scope: strings.Repeat("b", 64)}}, Entries: map[string]*liveEntryRecord{}}
	refs := make([]string, 0, 128)
	for i := range 128 {
		ref, err := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: fmt.Sprintf("overlay/%04d/", i) + strings.Repeat("a", 2048)})
		if err != nil {
			t.Fatal(err)
		}
		input := ref.String()
		refs = append(refs, input)
		metadata := live.Metadata{Ref: input, Role: "overlay", Entry: "overlay", Size: 512, PayloadSize: 512}
		record.Entries[liveObjectKey("binding", ref)] = &liveEntryRecord{Binding: "binding", Input: input, Metadata: metadata, Received: &LiveReceived{Input: input, Metadata: metadata, KeyID: record.KeyID, LocalRef: "file:///audit/layer"}}
	}
	slices.Sort(refs)
	public, err := NewLiveDiskReport(DiskReport{Refs: true, DiskRefs: refs, RemovedRefs: []string{}}, refs)
	if err != nil {
		t.Fatal(err)
	}
	publicBytes, _ := json.Marshal(public)
	recordBytes, _ := json.Marshal(record)
	t.Logf("valid public report bytes=%d, completed local record bytes=%d, reused portable-config cap=%d", len(publicBytes), len(recordBytes), config.MaxPortableConfigBytes)
	if len(publicBytes) >= config.MaxPortableConfigBytes || len(recordBytes) <= config.MaxPortableConfigBytes {
		t.Fatal("fixture does not isolate local graph limit")
	}
	directory := t.TempDir()
	private := filepath.Join(directory, ".live")
	if err := os.Mkdir(private, 0700); err != nil {
		t.Fatal(err)
	}
	owner := &LiveOwner{directory: private, record: record}
	owner.mu.Lock()
	err = owner.saveLocked()
	owner.mu.Unlock()
	if err != nil {
		t.Fatalf("valid graph rejected: %v", err)
	}
	if _, err := readLiveOwnerRecord(directory); err != nil {
		t.Fatal("large record reopen:", err)
	}
}

func TestColdMetadataUsesBackgroundPriority(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	key := [32]byte{9}
	ref, err := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/cold-priority"})
	if err != nil {
		t.Fatal(err)
	}
	scope, err := live.Scope([]string{ref.String()})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	priority := make(chan uint8, 1)
	errors := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			errors <- err
			return
		}
		defer conn.Close()
		tunnel, err := live.AuthenticateServer(ctx, conn, key, scope)
		if err != nil {
			errors <- err
			return
		}
		server := &http2.Server{MaxConcurrentStreams: 32}
		server.ServeConn(tunnel, &http2.ServeConnOpts{Context: ctx, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			frame, err := live.ReadFrame(r.Body)
			if err != nil {
				errors <- err
				return
			}
			var registration struct {
				Priority uint8 `json:"priority"`
			}
			if err = json.Unmarshal(frame.Payload, &registration); err != nil {
				errors <- err
				return
			}
			priority <- registration.Priority
			<-r.Context().Done()
		})})
	}()
	storage, err := NewProcessStorageWithCustomerKey(nil, func() ([32]byte, error) { return key, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	endpoint, err := live.ParseEndpoint("tcp:" + listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	owner, err := storage.NewLiveOwner(ctx, LiveOptions{Directory: t.TempDir(), Owner: "audit", EnableCheckpoint: true, Inputs: []live.Input{{Endpoint: endpoint}}})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	if err = owner.Declare(ref, ""); err != nil {
		t.Fatal(err)
	}
	select {
	case p := <-priority:
		if p != 1 {
			t.Fatalf("cold layer registration is sent as priority=%d (foreground), want 1 (background)", p)
		}
	case err := <-errors:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestLiveReceiveConcurrencyAbove32(t *testing.T) {
	storage, err := NewProcessStorageWithCustomerKey(nil, func() ([32]byte, error) { return [32]byte{1}, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	owner, err := storage.NewLiveOwner(t.Context(), LiveOptions{Directory: t.TempDir(), Owner: "test", EnableCheckpoint: true, ReceiveConcurrency: 33})
	if err != nil {
		t.Fatal(err)
	}
	owner.Close()
}

func TestLargeLiveImportsRoundTrip(t *testing.T) {
	directory := t.TempDir()
	private := filepath.Join(directory, ".live")
	if err := os.Mkdir(private, 0700); err != nil {
		t.Fatal(err)
	}
	imports := map[string]liveImport{}
	for i := range 1024 {
		id := fmt.Sprintf("%032x", i)
		imports["b"+id] = liveImport{Directory: "/" + strings.Repeat("a", 1024), Generation: "generation", Binding: id}
	}
	if err := writeLiveMetadata(private, "imports.json", imports); err != nil {
		t.Fatal(err)
	}
	got, err := readLiveImports(directory)
	if err != nil || len(got) != len(imports) {
		t.Fatal(len(got), err)
	}
}

func TestColdMetadataPromotesWhenForegroundJoins(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	key := [32]byte{9}
	ref, _ := manifest.NewLiveRef(manifest.LiveLocator{ArtifactID: "overlay/promote-cold"})
	scope, _ := live.Scope([]string{ref.String()})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	registered, promoted := make(chan error, 1), make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			registered <- err
			return
		}
		defer conn.Close()
		tunnel, err := live.AuthenticateServer(ctx, conn, key, scope)
		if err != nil {
			registered <- err
			return
		}
		(&http2.Server{}).ServeConn(tunnel, &http2.ServeConnOpts{Context: ctx, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			frame, err := live.ReadFrame(r.Body)
			if err != nil {
				registered <- err
				return
			}
			var registration live.Registration
			if err = json.Unmarshal(frame.Payload, &registration); err != nil || registration.Priority != 1 {
				registered <- fmt.Errorf("cold REGISTER: %+v %v", registration, err)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			metadata, _ := json.Marshal(live.Metadata{Ref: ref.String(), Role: "overlay", Entry: "overlay", Size: 512, PayloadSize: 512})
			if err = live.WriteFrame(w, live.Frame{Op: live.MetaOp, Payload: metadata}); err != nil {
				registered <- err
				return
			}
			if err = http.NewResponseController(w).Flush(); err != nil {
				registered <- err
				return
			}
			registered <- nil
			frame, err = live.ReadFrame(r.Body)
			if err != nil || frame.Op != live.PromoteOp {
				promoted <- fmt.Errorf("expected PROMOTE: %+v %v", frame, err)
				return
			}
			promoted <- nil
			runs := make([]byte, 19)
			binary.BigEndian.PutUint16(runs[8:10], 1)
			runs[10] = 2
			binary.BigEndian.PutUint64(runs[11:], 512)
			live.WriteFrame(w, live.Frame{Op: live.RunsOp, Payload: runs})
			http.NewResponseController(w).Flush()
			<-r.Context().Done()
		})})
	}()
	storage, err := NewProcessStorageWithCustomerKey(nil, func() ([32]byte, error) { return key, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	endpoint, _ := live.ParseEndpoint("tcp:" + listener.Addr().String())
	owner, err := storage.NewLiveOwner(ctx, LiveOptions{Directory: t.TempDir(), Owner: "test", EnableCheckpoint: true, Inputs: []live.Input{{Endpoint: endpoint}}})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	if err = owner.Declare(ref, ""); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-registered:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	opened := make(chan error, 1)
	go func() {
		s, _, err := owner.Open(ctx, ref, "")
		if s != nil {
			s.Close()
		}
		opened <- err
	}()
	select {
	case err = <-promoted:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("demand did not promote", ctx.Err())
	}
	select {
	case err = <-opened:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("promoted metadata did not open", ctx.Err())
	}
}
