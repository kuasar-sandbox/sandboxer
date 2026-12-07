package live

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func TestPublishedAuthenticationVectors(t *testing.T) {
	scope, err := Scope([]string{vectorRef})
	if err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(scope[:]) != "a5d85a0b5e35f04d88229c0207bd3e5d33bbe66b61dc0e59c60e7dbb499e4f5a" {
		t.Fatalf("scope %x", scope)
	}
	var key, c, s [32]byte
	for i := range c {
		c[i], s[i] = 1, 2
	}
	for role, want := range map[string]string{"client": "d56997830afef2095fc034880286a7fda8f25ea7b18c9a2377976767d4e0a303", "server": "d3b686aa108ca267106065a43a46a45ed297291e29f9e028ecb540db6183974b"} {
		got := sessionProof(key, role, c, s, scope)
		if hex.EncodeToString(got[:]) != want {
			t.Fatalf("%s proof %x", role, got)
		}
	}
	if _, err := Scope([]string{vectorRef, vectorRef}); err == nil {
		t.Fatal("duplicate scope member")
	}
}

func TestMutualHandshakeAndWrongKey(t *testing.T) {
	for _, wrong := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		a, b := net.Pipe()
		key := [32]byte{7}
		clientKey := key
		if wrong {
			clientKey[0]++
		}
		scope, _ := Scope([]string{vectorRef})
		done := make(chan error, 1)
		go func() {
			defer a.Close()
			conn, err := AuthenticateServer(ctx, a, key, scope)
			if err == nil {
				var msg [4]byte
				_, err = io.ReadFull(conn, msg[:])
				if err == nil && string(msg[:]) != "ping" {
					err = fmt.Errorf("tunnel got %q", msg)
				}
			}
			done <- err
		}()
		conn, got, err := AuthenticateClient(ctx, b, clientKey, &scope)
		if !wrong && (err != nil || got != scope) {
			t.Fatalf("handshake: %x %v", got, err)
		}
		if wrong && err == nil {
			t.Fatal("accepted wrong key")
		}
		if err == nil {
			if _, err := conn.Write([]byte("ping")); err != nil {
				t.Fatal(err)
			}
		}
		b.Close()
		serverErr := <-done
		cancel()
		if (serverErr != nil) != wrong {
			t.Fatalf("server err=%v wrong=%v", serverErr, wrong)
		}
	}
}

func TestHandshakePreservesBufferedH2BytesAndRejectsSuccessFraming(t *testing.T) {
	for _, extra := range []string{"", "Content-Length: 0\r\n", "Transfer-Encoding: chunked\r\n"} {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		a, b := net.Pipe()
		key, scope, server := [32]byte{7}, [32]byte{8}, [32]byte{9}
		done := make(chan error, 1)
		go func() {
			defer a.Close()
			reader := bufio.NewReader(a)
			_, h, err := readHead(reader)
			if err != nil {
				done <- err
				return
			}
			client, err := parseHex(h["live-client-nonce"])
			if err != nil {
				done <- err
				return
			}
			err = writeFull(a, []byte(fmt.Sprintf("HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: KuasarLive\r\nContent-Length: 0\r\nLive-Server-Nonce: %x\r\nLive-Scope: %x\r\n\r\n", server, scope)))
			if err != nil {
				done <- err
				return
			}
			_, _, err = readHead(reader)
			if err == nil {
				proof := sessionProof(key, "server", client, server, scope)
				err = writeFull(a, []byte(fmt.Sprintf("HTTP/1.1 200 Connection Established\r\n%sLive-Server-Proof: %x\r\n\r\nH2 bytes", extra, proof)))
			}
			done <- err
		}()
		conn, _, err := AuthenticateClient(ctx, b, key, &scope)
		if extra == "" {
			if err != nil {
				t.Fatal(err)
			}
			var payload [8]byte
			if _, err = io.ReadFull(conn, payload[:]); err != nil || string(payload[:]) != "H2 bytes" {
				t.Fatalf("buffered %q: %v", payload, err)
			}
		} else if err == nil {
			t.Fatal("accepted framing on successful CONNECT")
		}
		b.Close()
		<-done
		cancel()
	}
}

func TestHandshakeHeaderBoundsDuplicatesAndCancellation(t *testing.T) {
	for _, raw := range []string{
		"HTTP/1.1 401 Unauthorized\r\nLive-Scope: a\r\nlive-scope: b\r\n\r\n",
		"HTTP/1.1 401 Unauthorized\r\n Scope: a\r\n\r\n",
		"HTTP/1.1 401 Unauthorized\n\n",
		"HTTP/1.1 401 Unauthorized\r\nX: " + strings.Repeat("x", MaxJSON) + "\r\n\r\n",
	} {
		if _, _, err := readHead(bufio.NewReader(bytes.NewBufferString(raw))); err == nil {
			t.Fatal("accepted invalid HTTP headers")
		}
	}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := AuthenticateServer(ctx, a, [32]byte{}, [32]byte{}); done <- err }()
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("canceled handshake succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt handshake")
	}
}
