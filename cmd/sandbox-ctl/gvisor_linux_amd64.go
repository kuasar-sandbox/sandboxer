// Copyright 2027 The Kuasar Sandbox Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"debug/buildinfo"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"strings"
	"time"

	"github.com/kuasar-sandbox/gvisor/kslaunch"
	"github.com/kuasar-sandbox/gvisor/runsc/version"
)

const gvisorModule = "github.com/kuasar-sandbox/gvisor"

// gvisorCmd is private to the SDK. The launcher and its pipes live for one
// sandbox generation. Sentry is an optional host package, not part of KVM.
func gvisorCmd(args []string) int {
	if len(args) == 1 && args[0] == "--check" {
		if err := checkSentry(); err != nil {
			fmt.Fprintln(os.Stderr, "gvisor:", err)
			return 1
		}
		args = []string{"--version"}
	}
	os.Args = append(os.Args[:1], args...)
	kslaunch.Main()
	return 0
}

// Archive integrity is verified at installation. Before launch also require
// matching embedded module records and the same linked Sentry build identity.
func checkSentry() error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	dir := filepath.Join(filepath.Dir(self), "gvisor-bin")
	for _, name := range []string{"gvisor_sentry", "gvisor-sentry-prewarmer", "gvisor-proc-umounter"} {
		info, err := os.Lstat(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
			return fmt.Errorf("expected executable file %s", name)
		}
	}
	cli, ok := debug.ReadBuildInfo()
	if !ok {
		return errors.New("missing sandbox-ctl build information")
	}
	path := filepath.Join(dir, "gvisor_sentry")
	sentry, err := buildinfo.ReadFile(path)
	if err != nil {
		return fmt.Errorf("inspect Sentry: %w", err)
	}
	if err := matchSentryModule(cli, sentry); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, path, "--version").Output()
	if err != nil {
		return fmt.Errorf("probe Sentry: %w", err)
	}
	line, _, _ := strings.Cut(string(output), "\n")
	build := version.Version()
	hash, ok := strings.CutPrefix(build, "kuasar-v1-")
	if _, err := hex.DecodeString(hash); !ok || len(hash) != 64 || err != nil || line != "runsc version "+build {
		return fmt.Errorf("Sentry build mismatch: launcher %q, Sentry %q", build, line)
	}
	return nil
}

func matchSentryModule(cli, sentry *debug.BuildInfo) error {
	if cli.GoVersion != sentry.GoVersion || sentry.Path != gvisorModule+"/runsc/cmd/sentry" {
		return errors.New("incompatible Sentry toolchain or main package")
	}
	for _, info := range []*debug.BuildInfo{cli, sentry} {
		settings := make(map[string]string)
		for _, s := range info.Settings {
			settings[s.Key] = s.Value
		}
		if settings["GOOS"] != "linux" || settings["GOARCH"] != "amd64" || settings["GOAMD64"] != "v1" || settings["CGO_ENABLED"] != "0" || settings["GOEXPERIMENT"] != "" {
			return errors.New("incompatible gVisor target or build settings")
		}
	}
	for _, dep := range cli.Deps {
		if dep.Path == gvisorModule && dep.Replace == nil && strings.HasPrefix(dep.Version, "v") &&
			strings.HasPrefix(dep.Sum, "h1:") && *dep == sentry.Main {
			return nil
		}
	}
	return errors.New("gVisor module path, version or checksum mismatch")
}
