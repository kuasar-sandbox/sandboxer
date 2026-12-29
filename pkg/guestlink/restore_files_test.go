package guestlink

import (
	"context"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
)

func TestOpenMUXViaRestoreFilesContext(t *testing.T) {
	for _, kind := range []string{proto.TypeRestoreAck, proto.TypeError} {
		t.Run(kind, func(t *testing.T) {
			base := filepath.Join(t.TempDir(), "vsock.sock")
			clear := ""
			proxy := newFakeCHProxy(t, base, func(c net.Conn) {
				req, err := proto.ReadMessage(c)
				if err != nil || req.Type != proto.TypeRestoreNetworkFiles || req.Epoch != 7 || req.WallclockNs <= 0 ||
					req.Network == nil || req.Network.Hostname != "new" || req.NetworkFiles == nil ||
					req.NetworkFiles.Hosts == nil || *req.NetworkFiles.Hosts != "" || req.NetworkFiles.ResolvConf != nil {
					t.Errorf("wrong restore request: %+v (%v)", req, err)
					return
				}
				_ = proto.WriteMessage(c, &proto.Message{Type: kind, Msg: "unknown type", Epoch: req.Epoch, Stdio: &proto.StdioSpec{Stdout: true}})
				_, _ = io.Copy(io.Discard, c)
			})
			defer proxy.close()
			conn, spec, err := OpenMUXViaRestoreFilesContext(context.Background(), &HostClient{BasePath: base}, 7,
				&proto.NetworkSpec{Hostname: "new"}, &proto.NetworkFiles{Hosts: &clear}, 2*time.Second)
			if conn != nil {
				defer conn.Close()
			}
			if kind == proto.TypeRestoreAck {
				if err != nil || !spec.Stdout {
					t.Fatalf("ack=%+v err=%v", spec, err)
				}
			} else if conn != nil || err == nil || !strings.Contains(err.Error(), "unknown type") {
				t.Fatalf("guest rejection ignored: conn=%v err=%v", conn, err)
			}
		})
	}
}
