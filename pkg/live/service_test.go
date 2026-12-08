package live

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

func serviceFixture(t *testing.T, endpoint Endpoint, options ServiceOptions) (*Service, [32]byte, string) {
	t.Helper()
	ref := testRef(t, "service")
	key := [32]byte{3}
	source, err := sparse.NewSource(strings.NewReader("payload"), 7, nil)
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewServer(key, map[string]OpenArtifact{ref: func(context.Context) (*Artifact, error) {
		return &Artifact{Metadata: Metadata{Ref: ref, Role: "overlay", Entry: "overlay", Size: 7, PayloadSize: 7}, Source: source, Close: func() error { return nil }}, nil
	}}, 2)
	if err != nil {
		t.Fatal(err)
	}
	service, err := ListenService(server, endpoint, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { service.Close() })
	return service, key, ref
}

func TestServiceAdmissionSlotReuseAndIdle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, key, _ := serviceFixture(t, Endpoint{Network: "tcp", Address: "127.0.0.1:0"}, ServiceOptions{MaxSessions: 1, InitTimeout: time.Second, IdleTimeout: 100 * time.Millisecond})
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx) }()
	open := func() (*Session, error) {
		conn, err := net.Dial("tcp", s.Endpoint().Address)
		if err != nil {
			return nil, err
		}
		return NewSession(ctx, conn, key, nil)
	}
	first, err := open()
	if err != nil {
		t.Fatal(err)
	}
	if second, err := open(); err == nil {
		second.Close()
		t.Fatal("accepted over max-sessions")
	}
	first.Close()
	deadline := time.Now().Add(time.Second)
	for {
		s.mu.Lock()
		active := s.active
		s.mu.Unlock()
		if active == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("session slot not released")
		}
		time.Sleep(time.Millisecond)
	}
	second, err := open()
	if err != nil {
		t.Fatal("released slot not reusable", err)
	}
	second.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("idle shutdown hung")
	}
}

func TestServiceWindowDrainsAdmittedSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, key, ref := serviceFixture(t, Endpoint{Network: "tcp", Address: "127.0.0.1:0"}, ServiceOptions{MaxSessions: 1, Timeout: 50 * time.Millisecond})
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx) }()
	conn, err := net.Dial("tcp", s.Endpoint().Address)
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewSession(ctx, conn, key, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	deadline := time.Now().Add(time.Second)
	for {
		s.mu.Lock()
		closed := s.admissionClosed
		s.mu.Unlock()
		if closed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("admission window remained open")
		}
		time.Sleep(time.Millisecond)
	}
	source, err := client.Open(ctx, ref, false)
	if err != nil {
		t.Fatal("existing session lost after window", err)
	}
	data := make([]byte, 7)
	if _, err := source.ReadAt(ctx, data, 0); err != nil || string(data) != "payload" {
		t.Fatal(string(data), err)
	}
	source.Close()
	client.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("window shutdown hung")
	}
}

func TestServiceInitAndSocketOwnership(t *testing.T) {
	path := filepath.Join(t.TempDir(), "live.sock")
	s, _, _ := serviceFixture(t, Endpoint{Network: "unix", Address: path}, ServiceOptions{MaxSessions: 1, InitTimeout: 5 * time.Millisecond})
	if err := s.Serve(context.Background()); err == nil || !strings.Contains(err.Error(), "init-timeout") {
		t.Fatal(err)
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("owned socket leaked", err)
	}
	s, _, _ = serviceFixture(t, Endpoint{Network: "unix", Address: path}, ServiceOptions{MaxSessions: 1})
	if err := os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("replacement"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "replacement" {
		t.Fatal("removed someone else's socket/path", err)
	}
}
