package live

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

func TestGateOnlyWritesAfterCompleteGrant(t *testing.T) {
	for _, action := range []string{"go", "abort", "ready", "partial", "oversized", "expired", "eof", "timeout"} {
		t.Run(action, func(t *testing.T) {
			control, child := net.Pipe()
			peer, data := net.Pipe()
			defer peer.Close()
			defer data.Close()
			defer control.Close()
			defer child.Close()
			until := time.Now().Add(3 * time.Second)
			if action == "timeout" {
				until = time.Now().Add(100 * time.Millisecond)
			}
			complete := make(chan error, 1)
			go func() { complete <- ReleaseGate(child, data, []byte("{}"), until) }()
			body, _, err := ReadGate(control, GateReady)
			if err != nil || string(body) != "{}" {
				t.Fatal(body, err)
			}
			response := []byte("HTTP/1.1 200 OK\r\n\r\n\x00\x00\x00\x02{}")
			grant, err := EncodeGate(GateGo, response, until)
			if err != nil {
				t.Fatal(err)
			}
			switch action {
			case "abort":
				grant, _ = EncodeGate(GateAbort, nil, time.Time{})
			case "ready":
				grant, _ = EncodeGate(GateReady, []byte("{}"), time.Time{})
				grant = grant[:5]
			case "partial":
				grant = grant[:len(grant)-1]
			case "oversized":
				binary.BigEndian.PutUint32(grant[1:], 1<<31)
				grant = grant[:5]
			case "expired":
				clear(grant[5:9])
				grant = grant[:9]
			case "eof", "timeout":
				grant = nil
			}
			if len(grant) > 0 {
				if _, err = control.Write(grant); err != nil {
					t.Fatal(err)
				}
			}
			if action != "timeout" {
				control.Close()
			}
			peer.SetReadDeadline(time.Now().Add(time.Second))
			if action == "go" {
				got := make([]byte, len(response))
				if _, err = io.ReadFull(peer, got); err != nil || !bytes.Equal(got, response) {
					t.Fatal(err, got)
				}
				if err = <-complete; err != nil {
					t.Fatal(err)
				}
				return
			}
			if err = <-complete; err == nil {
				t.Fatal("accepted incomplete grant")
			}
			data.Close()
			if n, _ := peer.Read(make([]byte, 1)); n != 0 {
				t.Fatal("wrote before complete grant")
			}
		})
	}
}

func TestGatePrepareExactBoundary(t *testing.T) {
	for _, prefix := range []bool{true, false} {
		parent, child := net.Pipe()
		frame, err := EncodeGate(GatePrepare, []byte(`{"sandboxID":"s","checkpointID":"c","diskName":"data"}`), time.Now().Add(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if prefix {
			frame = frame[1:]
		}
		go func() { parent.Write(append(frame, 42)); parent.Close() }()
		selection, deadline, err := PrepareGate(child, prefix)
		if err != nil || selection.DiskName != "data" || time.Until(deadline) <= 0 {
			t.Fatal(selection, deadline, err)
		}
		var rest [1]byte
		if _, err = io.ReadFull(child, rest[:]); err != nil || rest[0] != 42 {
			t.Fatal("consumed next frame", err)
		}
		child.Close()
	}
}
