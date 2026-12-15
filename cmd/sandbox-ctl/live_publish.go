package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"syscall"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
)

// IsBoolFlag makes a bare --live consume no following argument. Values are
// accepted only after '='; the following positional argument remains SOURCE.
type optionalLiveFlag struct {
	enabled bool
	value   string
}

func (f *optionalLiveFlag) String() string { return f.value }
func (*optionalLiveFlag) IsBoolFlag() bool { return true }
func (f *optionalLiveFlag) Set(value string) error {
	if f.enabled {
		return errors.New("publish accepts one --live target")
	}
	f.enabled = true
	if value == "true" {
		f.value = ""
		return nil
	}
	if value == "" {
		return errors.New("--live= requires an endpoint or dry-run")
	}
	if value != "dry-run" {
		if _, err := live.ParseEndpoint(value); err != nil {
			return err
		}
	}
	f.value = value
	return nil
}

func validateLiveFlags(flag optionalLiveFlag, options live.ServiceOptions, explicit map[string]bool) error {
	controls := []string{"max-sessions", "timeout", "session-timeout", "init-timeout", "idle-timeout"}
	if !flag.enabled {
		for _, name := range controls {
			if explicit[name] {
				return fmt.Errorf("--%s requires --live", name)
			}
		}
		return nil
	}
	for _, name := range []string{"output", "to-ref-location", "mode", "from", "config"} {
		if explicit[name] {
			return fmt.Errorf("--live requires frozen SOURCE and does not accept --%s", name)
		}
	}
	if err := options.Validate(); err != nil {
		return err
	}
	if flag.value == "dry-run" {
		for _, name := range controls {
			if explicit[name] {
				return fmt.Errorf("Live dry-run does not accept --%s", name)
			}
		}
	} else if endpoint, err := live.ParseEndpoint(flag.value); err == nil && endpoint.Network == "fd" {
		for _, name := range []string{"max-sessions", "timeout", "init-timeout", "idle-timeout"} {
			if explicit[name] {
				return fmt.Errorf("Live FD service does not accept --%s", name)
			}
		}
	}
	return nil
}

func liveReady(writer io.Writer, plan *artifact.LivePlan, jsonOutput bool) error {
	var data []byte
	var err error
	if plan.Disk != nil {
		data, err = json.Marshal(struct {
			Disk artifact.DiskV1 `json:"disk"`
			artifact.LiveDiskReport
		}{*plan.Disk, plan.DiskReport})
	} else if jsonOutput {
		data, err = json.Marshal(plan.Report)
	} else {
		data = []byte(plan.Result.Ref)
	}
	if err != nil {
		return err
	}
	if len(data) > config.MaxPortableConfigBytes {
		return errors.New("Live ready report exceeds metadata limit")
	}
	buffer := bufio.NewWriter(writer)
	if _, err = buffer.Write(append(data, '\n')); err != nil {
		return err
	}
	return buffer.Flush()
}

func defaultLiveEndpoint(scope [32]byte) (live.Endpoint, error) {
	base := os.Getenv("XDG_RUNTIME_DIR")
	if base == "" {
		base = "/run/user/" + fmt.Sprint(os.Getuid())
	}
	directory := filepath.Join(base, "kuasar-live")
	if err := os.MkdirAll(directory, 0700); err != nil {
		return live.Endpoint{}, err
	}
	info, err := os.Lstat(directory)
	if err != nil {
		return live.Endpoint{}, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 || !ok || int(stat.Uid) != os.Getuid() {
		return live.Endpoint{}, errors.New("Live default control directory must be owned by this user with mode 0700")
	}
	return live.Endpoint{Network: "unix", Address: filepath.Join(directory, hex.EncodeToString(scope[:16])+".sock")}, nil
}

func runLivePublish(ctx context.Context, storage *artifact.ProcessStorage, source artifact.FrozenPublishSource, locations config.RefLocations, rewrite artifact.RewriteOptions, value string, options live.ServiceOptions, jsonOutput bool, stdout, stderr io.Writer, gate *publishGate) (retErr error) {
	var endpoint live.Endpoint
	var connected net.Conn
	if value != "" && value != "dry-run" {
		var err error
		endpoint, err = live.ParseEndpoint(value)
		if err != nil {
			return err
		}
		if endpoint.Network == "fd" {
			borrowed := os.NewFile(uintptr(endpoint.FD), "live-publication-connection")
			if borrowed == nil {
				return errors.New("Live FD is invalid")
			}
			// The command owns its inherited descriptor. SDK AcquireFDs borrows
			// callers' handles and never closes their originals.
			defer borrowed.Close()
			connections, err := live.AcquireFDs([]*os.File{borrowed})
			if err != nil {
				return err
			}
			connected = connections[0]
			defer connected.Close()
		}
	}
	publisher, err := artifact.NewPublisher(storage, artifact.PublicationTarget{Kind: artifact.PublicationLive}, locations, nil)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, publisher.Close()) }()
	plan, err := gate.plan(ctx, publisher, source, rewrite)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, plan.Close()) }()
	if gate != nil && (connected == nil || len(plan.References()) == 0) {
		return errors.New("managed Live view needs a connected FD and a nonempty inventory")
	}
	if len(plan.References()) == 0 || value == "dry-run" {
		return liveReady(stdout, plan, jsonOutput)
	}
	keyFunc := storage.CustomerKeyFunc()
	if keyFunc == nil {
		return errors.New("Live authentication requires a customer key")
	}
	key, err := keyFunc()
	if err != nil {
		return fmt.Errorf("Live authentication key: %w", err)
	}
	defer clear(key[:])
	server, err := plan.Server(key, 0)
	if err != nil {
		return err
	}
	if connected != nil {
		if gate != nil {
			if err := gate.release(connected, plan); err != nil {
				return err
			}
		} else if err := liveReady(stdout, plan, jsonOutput); err != nil {
			return err
		}
		return live.ServeConnected(ctx, server, connected, options.SessionTimeout)
	}
	if value == "" {
		endpoint, err = defaultLiveEndpoint(server.Scope())
		if err != nil {
			return err
		}
	}
	service, err := live.ListenService(server, endpoint, options)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, service.Close()) }()
	if _, err := fmt.Fprintln(stderr, "Live endpoint:", service.Endpoint().String()); err != nil {
		return err
	}
	if err := liveReady(stdout, plan, jsonOutput); err != nil {
		return err
	}
	return service.Serve(ctx)
}
