package live

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"slices"
	"strings"
	"time"
)

const HandshakeTimeout = 10 * time.Second

var ErrScopeChanged = errors.New("live: service scope changed")
var ErrAuthentication = errors.New("live: authentication failed")

// Scope computes the v1 commitment of a fixed, sorted service inventory. It
// neither discovers dependencies nor changes a session's permissions.
func Scope(refs []string) ([32]byte, error) {
	h := sha256.New()
	writeLP(h, []byte("kuasar/live/scope/v1"))
	if uint64(len(refs)) > uint64(^uint32(0)) {
		return [32]byte{}, errors.New("live: scope too large")
	}
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(refs)))
	_, _ = h.Write(n[:])
	for i, ref := range refs {
		if err := serviceRef(ref); err != nil {
			return [32]byte{}, err
		}
		if i > 0 && refs[i-1] >= ref {
			return [32]byte{}, errors.New("live: scope must be sorted and unique")
		}
		writeLP(h, []byte(ref))
	}
	return [32]byte(h.Sum(nil)), nil
}

func writeLP(h hash.Hash, b []byte) {
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(b)))
	_, _ = h.Write(n[:])
	_, _ = h.Write(b)
}

func sessionProof(key [32]byte, role string, client, server, scope [32]byte) [32]byte {
	h := hmac.New(sha256.New, key[:])
	writeLP(h, []byte("kuasar/live/session/v1"))
	writeLP(h, []byte(role))
	_, _ = h.Write(client[:])
	_, _ = h.Write(server[:])
	_, _ = h.Write(scope[:])
	return [32]byte(h.Sum(nil))
}

func parseHex(s string) ([32]byte, error) {
	var v [32]byte
	if len(s) != 64 || strings.ToLower(s) != s {
		return v, errors.New("live: expected 64 lowercase hexadecimal characters")
	}
	_, err := hex.Decode(v[:], []byte(s))
	return v, err
}

type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedConn) Read(b []byte) (int, error) { return c.reader.Read(b) }

func handshakeDeadline(ctx context.Context, conn net.Conn) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	until := time.Now().Add(HandshakeTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(until) {
		until = d
	}
	if err := conn.SetDeadline(until); err != nil {
		return nil, err
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()); close(done) })
	return func() {
		if !stop() {
			<-done
		}
		_ = conn.SetDeadline(time.Time{})
	}, nil
}

// readHead reads only bounded CRLF-terminated HTTP/1.1 headers. It retains any
// bytes prefetched beyond the blank line for the single subsequent H2 owner.
func readHead(r *bufio.Reader) (string, map[string]string, error) {
	remaining := MaxJSON
	line := func() (string, error) {
		var all []byte
		for {
			part, err := r.ReadSlice('\n')
			remaining -= len(part)
			if remaining < 0 {
				return "", errors.New("live: HTTP headers exceed 16 KiB")
			}
			all = append(all, part...)
			if err == bufio.ErrBufferFull {
				continue
			}
			if err != nil {
				return "", err
			}
			if len(all) < 2 || all[len(all)-2] != '\r' {
				return "", errors.New("live: malformed HTTP line")
			}
			return string(all[:len(all)-2]), nil
		}
	}
	first, err := line()
	if err != nil {
		return "", nil, err
	}
	headers := map[string]string{}
	for {
		s, err := line()
		if err != nil {
			return "", nil, err
		}
		if s == "" {
			return first, headers, nil
		}
		name, value, ok := strings.Cut(s, ":")
		if !ok || name == "" {
			return "", nil, errors.New("live: malformed HTTP header")
		}
		for _, c := range name {
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || strings.ContainsRune("!#$%&'*+-.^_`|~", c)) {
				return "", nil, errors.New("live: invalid HTTP field name")
			}
		}
		for _, c := range value {
			if c == 0x7f || c < 0x20 && c != '\t' {
				return "", nil, errors.New("live: invalid HTTP field value")
			}
		}
		name = strings.ToLower(name)
		if _, exists := headers[name]; exists {
			return "", nil, errors.New("live: duplicate HTTP field")
		}
		headers[name] = strings.Trim(value, " \t")
	}
}

func checkConnect(line string, h map[string]string) error {
	if line != "CONNECT "+Authority+" HTTP/1.1" || h["host"] != Authority || h["live-version"] != "1" {
		return errors.New("live: invalid CONNECT authority or version")
	}
	if _, ok := h["transfer-encoding"]; ok {
		return errors.New("live: CONNECT cannot have a body")
	}
	if n, ok := h["content-length"]; ok && n != "0" {
		return errors.New("live: CONNECT cannot have a body")
	}
	return nil
}

func rejectHandshake(conn net.Conn, status int, cause error) error {
	reason := map[int]string{400: "Bad Request", 403: "Forbidden", 503: "Service Unavailable"}[status]
	_ = writeFull(conn, []byte(fmt.Sprintf("HTTP/1.1 %d %s\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", status, reason)))
	return cause
}

// AuthenticateServer performs both CONNECT exchanges on conn. On success the
// returned connection owns all buffered tunnel bytes. The caller owns conn and
// closes it on error. scope is computed once from the frozen service plan.
func AuthenticateServer(ctx context.Context, conn net.Conn, key, scope [32]byte) (net.Conn, error) {
	return authenticateServer(ctx, conn, key, scope, nil)
}

func authenticateServer(ctx context.Context, conn net.Conn, key, scope [32]byte, admit func() bool) (net.Conn, error) {
	clearDeadline, err := handshakeDeadline(ctx, conn)
	if err != nil {
		return nil, err
	}
	defer clearDeadline()
	reader := bufio.NewReader(conn)
	line, h, err := readHead(reader)
	if err != nil {
		return nil, rejectHandshake(conn, 400, err)
	}
	if err = checkConnect(line, h); err != nil {
		return nil, rejectHandshake(conn, 400, err)
	}
	for _, name := range []string{"authorization", "live-server-nonce", "live-scope"} {
		if _, exists := h[name]; exists {
			return nil, rejectHandshake(conn, 400, errors.New("live: unexpected initial proof"))
		}
	}
	client, err := parseHex(h["live-client-nonce"])
	if err != nil {
		return nil, rejectHandshake(conn, 400, err)
	}
	var server [32]byte
	if _, err = io.ReadFull(rand.Reader, server[:]); err != nil {
		return nil, err
	}
	challenge := fmt.Sprintf("HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: KuasarLive\r\nContent-Length: 0\r\nLive-Server-Nonce: %x\r\nLive-Scope: %x\r\n\r\n", server, scope)
	if err = writeFull(conn, []byte(challenge)); err != nil {
		return nil, err
	}
	line, h, err = readHead(reader)
	if err != nil {
		return nil, rejectHandshake(conn, 400, err)
	}
	if err = checkConnect(line, h); err != nil {
		return nil, rejectHandshake(conn, 400, err)
	}
	c, ce := parseHex(h["live-client-nonce"])
	s, se := parseHex(h["live-server-nonce"])
	sc, sce := parseHex(h["live-scope"])
	auth, hasPrefix := strings.CutPrefix(h["authorization"], "KuasarLive ")
	p, pe := parseHex(auth)
	if ce != nil || se != nil || sce != nil || pe != nil || !hasPrefix {
		return nil, rejectHandshake(conn, 400, errors.New("live: malformed challenge response"))
	}
	want := sessionProof(key, "client", client, server, scope)
	if c != client || s != server || sc != scope || !hmac.Equal(p[:], want[:]) {
		return nil, rejectHandshake(conn, 403, errors.New("live: authentication failed"))
	}
	if admit != nil && !admit() {
		return nil, rejectHandshake(conn, 503, errors.New("live: service admission is closed or full"))
	}
	proof := sessionProof(key, "server", client, server, scope)
	if err = writeFull(conn, []byte(fmt.Sprintf("HTTP/1.1 200 Connection Established\r\nLive-Server-Proof: %x\r\n\r\n", proof))); err != nil {
		return nil, err
	}
	return &bufferedConn{Conn: conn, reader: reader}, nil
}

// AuthenticateClient verifies the server proof and, when supplied, the exact
// expected scope. The returned commitment is retained for reconnects.
func AuthenticateClient(ctx context.Context, conn net.Conn, key [32]byte, expected *[32]byte) (net.Conn, [32]byte, error) {
	var scope [32]byte
	clearDeadline, err := handshakeDeadline(ctx, conn)
	if err != nil {
		return nil, scope, err
	}
	defer clearDeadline()
	var client [32]byte
	if _, err = io.ReadFull(rand.Reader, client[:]); err != nil {
		return nil, scope, err
	}
	request := fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\nLive-Version: 1\r\nLive-Client-Nonce: %x\r\n", Authority, Authority, client)
	if err = writeFull(conn, []byte(request+"\r\n")); err != nil {
		return nil, scope, err
	}
	reader := bufio.NewReader(conn)
	line, h, err := readHead(reader)
	if err != nil {
		return nil, scope, err
	}
	if !strings.HasPrefix(line, "HTTP/1.1 401 ") || h["www-authenticate"] != "KuasarLive" || h["content-length"] != "0" {
		return nil, scope, errors.New("live: invalid authentication challenge")
	}
	if _, ok := h["transfer-encoding"]; ok {
		return nil, scope, errors.New("live: challenge cannot have a body")
	}
	server, err := parseHex(h["live-server-nonce"])
	if err != nil {
		return nil, scope, err
	}
	scope, err = parseHex(h["live-scope"])
	if err != nil {
		return nil, scope, err
	}
	if expected != nil && !hmac.Equal(scope[:], expected[:]) {
		return nil, scope, ErrScopeChanged
	}
	proof := sessionProof(key, "client", client, server, scope)
	response := fmt.Sprintf("%sLive-Server-Nonce: %x\r\nLive-Scope: %x\r\nAuthorization: KuasarLive %x\r\n\r\n", request, server, scope, proof)
	if err = writeFull(conn, []byte(response)); err != nil {
		return nil, scope, err
	}
	line, h, err = readHead(reader)
	if err != nil {
		return nil, scope, err
	}
	if !strings.HasPrefix(line, "HTTP/1.1 200 ") {
		return nil, scope, ErrAuthentication
	}
	if slices.ContainsFunc([]string{"content-length", "transfer-encoding"}, func(k string) bool { _, ok := h[k]; return ok }) {
		return nil, scope, errors.New("live: successful CONNECT cannot have framing headers")
	}
	got, err := parseHex(h["live-server-proof"])
	if err != nil {
		return nil, scope, err
	}
	want := sessionProof(key, "server", client, server, scope)
	if !hmac.Equal(got[:], want[:]) {
		return nil, scope, ErrAuthentication
	}
	return &bufferedConn{Conn: conn, reader: reader}, scope, nil
}
