package live

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/http2"
)

// A real authenticated H2 peer refuses selected registrations before handling
// their bodies. Retrying must stay on that connection, be bounded, and leave
// non-REFUSED_STREAM errors intact.
func TestRegistrationRetriesOnlyOneRefusedStream(t *testing.T) {
	for _, tc := range []struct {
		name        string
		first, next http2.ErrCode
		attempts    int64
	}{
		{"refused-then-cancel", http2.ErrCodeRefusedStream, http2.ErrCodeCancel, 2},
		{"repeated-refusal", http2.ErrCodeRefusedStream, http2.ErrCodeRefusedStream, 2},
		{"cancel-is-not-retried", http2.ErrCodeCancel, http2.ErrCodeCancel, 1},
		{"protocol-is-not-retried", http2.ErrCodeProtocol, http2.ErrCodeProtocol, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			var attempts atomic.Int64
			done := make(chan error, 1)
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					done <- err
					return
				}
				defer conn.Close()
				stop := context.AfterFunc(ctx, func() { conn.Close() })
				defer stop()
				tunnel, err := AuthenticateServer(ctx, conn, [32]byte{}, [32]byte{})
				if err != nil {
					done <- err
					return
				}
				preface := make([]byte, len(http2.ClientPreface))
				if _, err = io.ReadFull(tunnel, preface); err != nil {
					done <- err
					return
				}
				if string(preface) != http2.ClientPreface {
					done <- errors.New("invalid H2 preface")
					return
				}
				framer := http2.NewFramer(tunnel, tunnel)
				if err = framer.WriteSettings(http2.Setting{ID: http2.SettingMaxConcurrentStreams, Val: 1}); err != nil {
					done <- err
					return
				}
				for {
					frame, err := framer.ReadFrame()
					if err != nil {
						done <- err
						return
					}
					switch f := frame.(type) {
					case *http2.SettingsFrame:
						if !f.IsAck() {
							err = framer.WriteSettingsAck()
						}
					case *http2.PingFrame:
						if !f.Flags.Has(http2.FlagPingAck) {
							err = framer.WritePing(true, f.Data)
						}
					case *http2.HeadersFrame:
						code := tc.next
						if attempts.Add(1) == 1 {
							code = tc.first
						}
						err = framer.WriteRSTStream(f.StreamID, code)
					}
					if err != nil {
						done <- err
						return
					}
				}
			}()
			conn, err := net.Dial("tcp", listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			session, err := NewSession(ctx, conn, [32]byte{}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { session.Close(); cancel(); <-done }()
			source, err := session.Open(ctx, testRef(t, "overlay/refused"), false)
			if source != nil {
				source.Close()
				t.Fatal("refused stream opened an artifact")
			}
			var streamErr http2.StreamError
			if !errors.As(err, &streamErr) || streamErr.Code != tc.next || attempts.Load() != tc.attempts {
				t.Fatalf("attempts=%d error=%v; want %d attempts, %v", attempts.Load(), err, tc.attempts, tc.next)
			}
			session.mu.Lock()
			streams := len(session.streams)
			session.mu.Unlock()
			if streams != 0 {
				t.Fatalf("terminal registration retained %d slots", streams)
			}
		})
	}
}
