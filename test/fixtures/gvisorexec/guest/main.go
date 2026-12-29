// Command guest probes live Sentry state across the same lifecycle events
// that bracket the memory and disk checkpoint. It runs only in the sandbox.
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"syscall"
	"time"

	"github.com/kuasar-sandbox/guest-runtime/pkg/lifecyclehook"
)

const (
	dir  = "/run/lifecycle-probe/"
	path = "/work/shared-state"
	gone = "/work/unlinked-state"
	size = 3 * 4096
)

// Distinct values on each generation and each backing prevent stale bytes
// from a previous checkpoint or a different mapping from going unnoticed.
func value(kind, id string) []byte {
	token := []byte(kind + " " + id + "\n")
	return bytes.Repeat(token, size/len(token)+1)[:size]
}

// Use one listener for all generations. A new UDP round trip from inside
// each restore callback proves readiness before the workload is resumed.
func startNetwork(wildcard bool) (net.Listener, error) {
	address := "192.0.2.2:18080"
	if wildcard {
		address = "0.0.0.0:18080"
	}
	ln, err := net.Listen("tcp4", address)
	if err != nil {
		return nil, err
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			c.SetDeadline(time.Now().Add(2 * time.Second))
			b := make([]byte, 16)
			if _, err := io.ReadFull(c, b); err == nil {
				c.Write(b)
			}
			c.Close()
		}
	}()
	return ln, nil
}

func networkRoundTrip(id string) error {
	target := "192.0.2.1:18081"
	if slices.Contains(os.Args[1:], "wildcard") && !slices.Contains(os.Args[1:], "bound-udp") {
		// An off-link destination also checks the gateway, including /32.
		target = "203.0.113.1:18081"
		want, mtu := "192.0.2.2/30", 1400
		if id != "cold" {
			want, mtu = "198.51.100.2/32", 1380
		}
		nic, err := net.InterfaceByName("eth0")
		if err != nil {
			return err
		}
		addrs, err := nic.Addrs()
		if err != nil {
			return err
		}
		if nic.MTU != mtu || !slices.ContainsFunc(addrs, func(addr net.Addr) bool { return addr.String() == want }) {
			return fmt.Errorf("eth0 addresses %v MTU %d, want %s MTU %d", addrs, nic.MTU, want, mtu)
		}
	}
	c, err := net.DialTimeout("udp4", target, time.Second)
	if err != nil {
		return err
	}
	defer c.Close()
	if err := c.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return err
	}
	if _, err := io.WriteString(c, id); err != nil {
		return err
	}
	b := make([]byte, len(id)+1)
	n, err := c.Read(b)
	if err != nil {
		return err
	}
	if string(b[:n]) != id {
		return fmt.Errorf("unexpected network response %q for %q", b[:n], id)
	}
	return nil
}

// The response after EOF exercises half-close through both relays.
func serveForward(ln net.Listener, port string) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go func() {
			defer c.Close()
			_, _ = c.Write([]byte("*"))
			b, err := io.ReadAll(io.LimitReader(c, 8192))
			if err == nil {
				_, _ = c.Write(append([]byte(port), b...))
			}
		}()
	}
}

// Write a distinct payload to all disks concurrently from the quiesce
// callback, without fsync. The sync barrier must cover these writes before
// the common checkpoint. Reopen on restore/abort to check each projection.
func diskEpoch(id string, write bool) error {
	const count = 8
	results := make(chan error, count)
	for i := range count {
		go func() {
			file := fmt.Sprintf("/d%d/epoch", i)
			want := value(file, id)
			if write {
				results <- os.WriteFile(file, want, 0644)
				return
			}
			got, err := os.ReadFile(file)
			if err == nil && !bytes.Equal(got, want) {
				err = fmt.Errorf("wrong epoch %q at %s", id, file)
			}
			results <- err
		}()
	}
	var err error
	for range count {
		err = errors.Join(err, <-results)
	}
	return err
}

func run() error {
	disks := slices.Contains(os.Args[1:], "disks")
	if disks {
		for _, port := range []string{"49983", "49999"} {
			ln, err := net.Listen("tcp4", "127.0.0.1:"+port)
			if err != nil {
				return err
			}
			defer ln.Close()
			go serveForward(ln, port)
		}
	}
	network := slices.Contains(os.Args[1:], "network")
	if network {
		wildcard := slices.Contains(os.Args[1:], "wildcard")
		if wildcard {
			// A wildcard TCP listener isolates the UDP veto. The loopback
			// listener must remain local across a successful reconfiguration.
			address := "0.0.0.0:18082"
			if slices.Contains(os.Args[1:], "bound-udp") {
				address = "192.0.2.2:18082"
			}
			udp, err := net.ListenPacket("udp4", address)
			if err != nil {
				return err
			}
			defer udp.Close()
			local, err := net.Listen("tcp4", "127.0.0.1:18083")
			if err != nil {
				return err
			}
			defer local.Close()
		}
		ln, err := startNetwork(wildcard)
		if err != nil {
			return err
		}
		defer ln.Close()
		if err := networkRoundTrip("cold"); err != nil {
			return err
		}
	}
	anon, err := syscall.Mmap(-1, 0, size, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	if err != nil {
		return err
	}
	defer syscall.Munmap(anon)
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := file.Truncate(size); err != nil {
		return err
	}
	shared, err := syscall.Mmap(int(file.Fd()), 0, size, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return err
	}
	defer syscall.Munmap(shared)
	fd, err := os.Create(gone)
	if err != nil {
		return err
	}
	defer fd.Close()
	if err := os.Remove(gone); err != nil {
		return err
	}
	log, err := os.Create(dir + "plugin.events")
	if err != nil {
		return err
	}
	defer log.Close()

	write := func(id string) error {
		copy(anon, value("anonymous", id))
		copy(shared, value("shared", id))
		_, err := fd.WriteAt(value("unlinked", id), 0)
		return err
	}
	check := func(id string) error {
		if !bytes.Equal(anon, value("anonymous", id)) {
			return fmt.Errorf("anonymous mapping changed for %s", id)
		}
		if !bytes.Equal(shared, value("shared", id)) {
			return fmt.Errorf("shared mapping changed for %s", id)
		}
		if _, err := os.Lstat(gone); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("unlinked path returned for %s: %v", id, err)
		}
		buf := make([]byte, size)
		if _, err := fd.ReadAt(buf, 0); err != nil {
			return err
		}
		if !bytes.Equal(buf, value("unlinked", id)) {
			return fmt.Errorf("unlinked file changed for %s", id)
		}
		return nil
	}
	if err := write("cold"); err != nil {
		return err
	}
	if disks {
		if err := diskEpoch("cold", true); err != nil {
			return err
		}
	}
	holding := ""
	last := "cold"
	handle := func(_ context.Context, event lifecyclehook.Event) error {
		switch event.Kind {
		case lifecyclehook.Quiesce:
			if holding != "" || event.ID == "" || event.ID == last {
				return fmt.Errorf("invalid quiesce %q after %q", event.ID, last)
			}
			if err := check(last); err != nil {
				return err
			}
			// Intentionally do not msync or read the file before capture.
			if err := write(event.ID); err != nil {
				return err
			}
			if disks {
				if err := diskEpoch(event.ID, true); err != nil {
					return err
				}
			}
			holding = event.ID
		case lifecyclehook.Restore, lifecyclehook.Resume:
			if holding == "" || event.ID != holding {
				return fmt.Errorf("ending %q while holding %q", event.ID, holding)
			}
			if err := check(event.ID); err != nil {
				return err
			}
			if disks {
				if err := diskEpoch(event.ID, false); err != nil {
					return err
				}
			}
			if network && event.Kind == lifecyclehook.Restore {
				if err := networkRoundTrip(event.ID); err != nil {
					return err
				}
			}
			holding, last = "", event.ID
		default:
			return fmt.Errorf("unexpected event %q", event.Kind)
		}
		_, err := fmt.Fprintln(log, event.Kind, event.ID)
		return err
	}
	sub, err := lifecyclehook.Subscribe(context.Background(), handle)
	if err != nil {
		return err
	}
	if err := os.WriteFile(dir+"plugin.ready", []byte("yes"), 0644); err != nil {
		return err
	}
	return sub.Wait()
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
