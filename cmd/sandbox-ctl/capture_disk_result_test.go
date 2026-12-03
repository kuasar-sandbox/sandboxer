package main

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/ctl"
)

func TestDiskCaptureResultFileExceedsControlFrameWithoutGrowingIt(t *testing.T) {
	for _, size := range []int{ctl.MaxMessageBytes + 1, config.MaxPortableConfigBytes, config.MaxPortableConfigBytes + 1} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			// A short socket directory avoids sockaddr_un limits independently
			// of the parent test name.
			dir, err := os.MkdirTemp("", "disk-result-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			if err := os.Mkdir(filepath.Join(dir, "sid"), 0700); err != nil {
				t.Fatal(err)
			}
			body := []byte(`{"kind":"disk","version":1,"size":4096,"base":"file://layer.overlay@digest:` + strings.Repeat("a", 64) + `"}`)
			body = append(body, bytes.Repeat([]byte(" "), size-len(body))...)
			path := filepath.Join(dir, "disk.json")
			if err := os.WriteFile(path, body, 0600); err != nil {
				t.Fatal(err)
			}
			ln, err := net.Listen("unix", filepath.Join(dir, "sid", "ctl.sock"))
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			done := make(chan error, 1)
			go func() {
				c, e := ln.Accept()
				if e != nil {
					done <- e
					return
				}
				defer c.Close()
				var request ctl.Request
				e = ctl.ReadMessage(c, &request)
				if e == nil && (request.Type != ctl.TypeExportRequest || request.DiskName != "data") {
					e = fmt.Errorf("unexpected request: %+v", request)
				}
				if e == nil {
					e = ctl.WriteMessage(c, &ctl.Response{Type: ctl.TypeExportDone, DiskPath: path})
				}
				done <- e
			}()
			var code int
			stdout, err := os.CreateTemp(dir, "stdout-")
			if err != nil {
				t.Fatal(err)
			}
			func() {
				previous := os.Stdout
				os.Stdout = stdout
				defer func() { os.Stdout = previous }()
				code = exportCmd([]string{"--sandbox-id", "sid", "--run-root", dir,
					"--disk", "data", "--output", filepath.Join(dir, "out"), "--json"})
			}()
			if err := stdout.Close(); err != nil {
				t.Fatal(err)
			}
			output, err := os.ReadFile(stdout.Name())
			if err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if size > config.MaxPortableConfigBytes {
				if code == 0 || len(output) != 0 {
					t.Fatalf("oversize accepted: code=%d output=%d", code, len(output))
				}
				return
			}
			if code != 0 || !bytes.Equal([]byte(output), append(body, '\n')) {
				t.Fatalf("large result was rejected or rewritten: code=%d output=%d want=%d", code, len(output), len(body)+1)
			}
			if ctl.MaxMessageBytes != 65536 {
				t.Fatal("control frame limit changed")
			}
		})
	}
}
