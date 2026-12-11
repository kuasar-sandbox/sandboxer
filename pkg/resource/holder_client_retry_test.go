package resource

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestHolderRegistrationRetainsLeaseAcrossReconnectFailure(t *testing.T) {
	for _, retry := range []bool{true, false} {
		t.Run(map[bool]string{true: "retry-until-cancelled", false: "terminal-rejection"}[retry], func(t *testing.T) {
			directory, err := os.MkdirTemp("", "holder-register-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(directory)
			socket := filepath.Join(directory, "ctl.sock")
			self, err := IdentifyProcess(os.Getpid())
			if err != nil {
				t.Fatal(err)
			}
			scope, err := ProcessCgroup(self.PID)
			if err != nil {
				t.Fatal(err)
			}
			rid, _ := NewClientID()
			hid, _ := NewClientID()
			parent, err := CreateLease(Lease{
				Version: InstanceLeaseVersion, ClientID: rid, SandboxID: "retry", Role: RoleRuntime, PID: self.PID, Process: self,
				ControllerSocket: socket, CgroupPath: filepath.Join(scope, "vmm"), CleanupScope: scope,
				CapacityMemory: 1 << 30, FloorMemory: 256 << 20, StartupMemory: 512 << 20, CapacityCPUMilli: 1000, FloorCPUMilli: 1000,
				ClientFeatures: []string{FeatureClientInstances},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer parent.Close()
			listener, err := net.Listen("unix", socket)
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			done := make(chan error, 1)
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					done <- err
					return
				}
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(2 * time.Second))
				req, err := ReadMessage(conn)
				if err != nil {
					done <- err
					return
				}
				if req.Type != TypeRegister || req.ClientID != hid || req.SourceClientID != rid {
					done <- errors.New("wrong registration identity")
					return
				}
				lease, owner, locked, err := InspectLease(InstanceLeasePath(socket, hid))
				if err != nil || !locked || owner != self.PID || lease.Process != self {
					done <- errors.New("original registration did not retain its lease")
					return
				}
				reason := "identity_conflict"
				if retry {
					reason = "resource_retry"
				}
				err = WriteMessage(conn, &Message{Type: TypeError, Reason: reason, Msg: "registration response"})
				// The retried dial really fails after the retryable response.
				// The original process must preserve its lease until cancellation.
				listener.Close()
				done <- err
			}()
			ctx, cancel := context.WithTimeout(t.Context(), 350*time.Millisecond)
			defer cancel()
			_, err = NewHolderClient(ctx, socket, hid, rid, self)
			if retry {
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("retry abandoned after dial failure: %v", err)
				}
			} else {
				var rejected *ControllerError
				if !errors.As(err, &rejected) || rejected.Reason != "identity_conflict" {
					t.Fatalf("terminal rejection was retried: %v", err)
				}
			}
			if serverErr := <-done; serverErr != nil {
				t.Fatal(serverErr)
			}
			_, _, locked, err := InspectLease(InstanceLeasePath(socket, hid))
			lease, readErr := ReadLease(InstanceLeasePath(socket, hid))
			if err != nil || readErr != nil || locked || lease.Process != self {
				t.Fatalf("failed registration did not leave exact unlocked inventory: %+v locked=%t err=%v", lease, locked, err)
			}
		})
	}
}
