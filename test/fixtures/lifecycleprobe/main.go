// lifecycle-probe is the guest application used by the real-VM lifecycle test.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/kuasar-sandbox/guest-runtime/pkg/lifecyclehook"
)

const stateDir = "/run/lifecycle-probe"

func marker(name, value string) error {
	return os.WriteFile(filepath.Join(stateDir, name), []byte(value), 0644)
}

// A denied connection is closed before issuing a challenge. A failed dial or
// a read timeout would also make Subscribe fail but would not prove admission.
func denied() error {
	conn, err := net.DialTimeout("unixpacket", "@sandbox.lifecycle.v1", time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
		return err
	}
	_, err = conn.Write([]byte(`{"type":"subscribe"}`))
	if err != nil && !errors.Is(err, syscall.EPIPE) && !errors.Is(err, syscall.ECONNRESET) {
		return err
	}
	var b [4096]byte
	n, err := conn.Read(b[:])
	if n == 0 && (errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET)) {
		return nil
	}
	return fmt.Errorf("wanted immediate close, received %q (%v)", b[:n], err)
}

func run(role string) error {
	switch role {
	case "deny":
		return denied()
	case "disabled":
		if err := denied(); err != nil {
			return err
		}
		if err := marker("disabled.ready", "yes"); err != nil {
			return err
		}
		for {
			time.Sleep(time.Hour)
		}
	case "main":
		// A child of an enabled role has the same uid and executable.
		if output, err := exec.Command("/lifecycle-probe", "deny").CombinedOutput(); err != nil {
			return fmt.Errorf("descendant admission: %s: %w", output, err)
		}
	case "plugin":
	default:
		return fmt.Errorf("unknown role %q", role)
	}

	log, err := os.Create(filepath.Join(stateDir, role+".events"))
	if err != nil {
		return err
	}
	defer log.Close()
	var holding string
	handle := func(ctx context.Context, event lifecyclehook.Event) error {
		if _, err := fmt.Fprintln(log, event.Kind, event.ID); err != nil {
			return err
		}
		switch event.Kind {
		case lifecyclehook.Quiesce:
			if holding != "" {
				return fmt.Errorf("already holding round %s", holding)
			}
			holding = event.ID
			if role == "main" {
				return marker("main.prepared", event.ID)
			}
			mode, err := os.ReadFile(filepath.Join(stateDir, "mode"))
			if err != nil {
				return err
			}
			switch strings.TrimSpace(string(mode)) {
			case "slow":
				<-ctx.Done()
				return ctx.Err()
			case "reject":
				// Ensure the rejection exercises partial preparation.
				for {
					data, _ := os.ReadFile(filepath.Join(stateDir, "main.prepared"))
					if string(data) == event.ID {
						return errors.New("probe rejected quiesce")
					}
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(5 * time.Millisecond):
					}
				}
			}
		case lifecyclehook.Resume, lifecyclehook.Restore:
			if event.ID != holding || holding == "" {
				return fmt.Errorf("ending %s while holding %q", event.ID, holding)
			}
			if role == "plugin" && event.Kind == lifecyclehook.Restore {
				mode, err := os.ReadFile(filepath.Join(stateDir, "mode"))
				if err != nil {
					return err
				}
				if strings.TrimSpace(string(mode)) == "slow-restore" {
					// Withhold ready on this clone. The host must report failure.
					<-ctx.Done()
					return ctx.Err()
				}
			}
			holding = ""
		}
		return nil
	}
	sub, err := lifecyclehook.Subscribe(context.Background(), handle)
	if err != nil {
		return err
	}
	if err := marker(role+".ready", "yes"); err != nil {
		return err
	}
	return sub.Wait()
}

func main() {
	if len(os.Args) != 2 {
		os.Exit(2)
	}
	if err := run(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
