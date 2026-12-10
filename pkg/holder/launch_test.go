package holder

import (
	"bytes"
	"context"
	"errors"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func launchScript(t *testing.T, body string) *Process {
	t.Helper()
	path := filepath.Join(t.TempDir(), "child")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0700); err != nil {
		t.Fatal(err)
	}
	p, err := Start(Launch{Executable: path})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		p.cmd.Process.Kill()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		p.WaitExit(ctx)
	})
	return p
}
func TestFailedReadyWaitsForActualCompetitionExit(t *testing.T) {
	p := launchScript(t, "exec 1>&-\nsleep 0.05\nexit 3\n")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := p.WaitReady(ctx); err == nil {
		t.Fatal("missing ready succeeded")
	}
	err := p.WaitExit(ctx)
	code, ok := err.(interface{ ExitCode() int })
	if !ok || code.ExitCode() != 3 {
		t.Fatalf("competition exit = %v", err)
	}
}
func TestAbortUnregisteredJoinsInheritedSourceProcess(t *testing.T) {
	p := launchScript(t, "exec sleep 30\n")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := p.AbortUnregistered(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.Done():
	default:
		t.Fatal("startup child still owns inherited files")
	}
}
func TestStartupAbortDoesNotKillReadyHolder(t *testing.T) {
	p := launchScript(t, "printf '%s\\n' '{\"event\":\"ready\",\"checkpoint_dir\":\"/tmp/c\",\"complete\":true,\"local\":1,\"pending\":0,\"provider\":null}'\nexec sleep 30\n")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := p.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.AbortUnregistered(ctx); !errors.Is(err, ErrConflict) {
		t.Fatalf("ready abort: %v", err)
	}
	select {
	case <-p.Done():
		t.Fatal("ready lifetime tied to launcher")
	default:
	}
}

func TestLostReadyRecoversCommittedChildProvider(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	owner, _ := resource.NewClientID()
	m := Metadata{Role: "memory", Entry: "memory", Size: 4096, PayloadSize: 4096}
	if err = store.Create(Record{Version: Version, ID: "lost-ready", Owner: owner, Origin: Origin{Kind: "memfd", Ref: "lost-ready"}, Metadata: &m}); err != nil {
		t.Fatal(err)
	}
	p := launchScript(t, "HOLDER_READY_DIRECTORY="+strconv.Quote(store.Directory)+" exec "+strconv.Quote(os.Args[0])+" -test.run=^TestLostReadyChild$ -test.timeout=10s\n")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err = p.WaitReady(ctx); err == nil {
		t.Fatal("expected lost ready line")
	}
	ready, err := RecoverReady(ctx, store, []string{"lost-ready"}, p.PID())
	if err != nil || ready.Pending != 1 || ready.Provider.Peer.PID != p.PID() {
		t.Fatalf("recovery: %+v %v", ready, err)
	}
	if _, err = RecoverReady(ctx, store, []string{"lost-ready"}, os.Getpid()); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("wrong child accepted: %v", err)
	}
	p.cmd.Process.Kill()
	p.WaitExit(ctx)
	if _, err = RecoverReady(ctx, store, []string{"lost-ready"}, p.PID()); err == nil {
		t.Fatal("dead provider accepted")
	}
}
func TestLostReadyChild(t *testing.T) {
	directory := os.Getenv("HOLDER_READY_DIRECTORY")
	if directory == "" {
		t.Skip("launcher child")
	}
	store, err := NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	r, err := store.Read("lost-ready")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := sparse.NewSource(bytes.NewReader(make([]byte, 4096)), 4096, nil)
	if err != nil {
		t.Fatal(err)
	}
	backend := &testBackend{stream: &testStream{Source: raw}, metadata: *r.Metadata, changed: make(chan struct{}), store: store, owner: r.Owner}
	service, err := Listen(store, r.Owner, backend)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	provider := service.Provider()
	if err = store.Update(r.ID, r.Owner, func(r *Record) error { r.Provider = &provider; return nil }); err != nil {
		t.Fatal(err)
	}
	os.Stdout.Close()
	time.Sleep(8 * time.Second)
}
