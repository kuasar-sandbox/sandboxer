// Copyright 2027 The Kuasar Sandbox Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"runtime/debug"
	"testing"
)

func TestSentryModulePair(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*debug.BuildInfo, *debug.BuildInfo)
	}{
		{"matching", nil},
		{"toolchain", func(_, s *debug.BuildInfo) { s.GoVersion = "newer" }},
		{"wrong executable", func(_, s *debug.BuildInfo) { s.Path = gvisorModule }},
		{"module", func(_, s *debug.BuildInfo) { s.Main.Path += "/other" }},
		{"version", func(_, s *debug.BuildInfo) { s.Main.Version = "v0.2.0" }},
		{"sum", func(_, s *debug.BuildInfo) { s.Main.Sum += "x" }},
		{"missing sum", func(c, s *debug.BuildInfo) { c.Deps[0].Sum, s.Main.Sum = "", "" }},
		{"replacement", func(c, s *debug.BuildInfo) { c.Deps[0].Replace = &s.Main }},
		{"arch", func(_, s *debug.BuildInfo) { s.Settings[1].Value = "arm64" }},
		{"missing dependency", func(c, _ *debug.BuildInfo) { c.Deps = nil }},
	} {
		t.Run(test.name, func(t *testing.T) {
			mod := debug.Module{Path: gvisorModule, Version: "v0.1.0", Sum: "h1:mock"}
			cli := &debug.BuildInfo{GoVersion: "go1.27.5", Deps: []*debug.Module{&mod}}
			sentry := &debug.BuildInfo{GoVersion: cli.GoVersion, Path: gvisorModule + "/runsc/cmd/sentry", Main: mod}
			for _, info := range []*debug.BuildInfo{cli, sentry} {
				info.Settings = []debug.BuildSetting{
					{Key: "GOOS", Value: "linux"}, {Key: "GOARCH", Value: "amd64"},
					{Key: "GOAMD64", Value: "v1"}, {Key: "CGO_ENABLED", Value: "0"},
				}
			}
			if test.change != nil {
				test.change(cli, sentry)
			}
			if err := matchSentryModule(cli, sentry); (err == nil) != (test.change == nil) {
				t.Fatalf("unexpected module check: %v", err)
			}
		})
	}
}
