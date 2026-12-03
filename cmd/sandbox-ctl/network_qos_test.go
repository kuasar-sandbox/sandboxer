package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
)

func TestNetworkQoSCLINormalization(t *testing.T) {
	for _, tc := range []struct {
		name, policy string
		want         config.NetworkQoSLimits
	}{
		{"zero", "network: { bandwidth: 0, pps: 0 }", config.NetworkQoSLimits{}},
		{"limited", "network: { bandwidth: 100MiB, pps: 100000 }", config.NetworkQoSLimits{Bandwidth: 104857600, PPS: 100000}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := strings.Replace(skeletonCold, "network: { bandwidth: 0, pps: 0 }", tc.policy, 1)
			path := filepath.Join(t.TempDir(), "sandbox.yaml")
			if err := os.WriteFile(path, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			for _, mode := range []string{"default", "restore"} {
				rc, out, stderr := captureInfoOutput(t, func() int {
					return configCmd([]string{"--config", path, "--mode", mode, "--check", "strict"})
				})
				if rc != 0 || stderr != "" {
					t.Fatalf("mode=%s rc=%d: %s", mode, rc, stderr)
				}
				cfg, presence, err := config.LoadConfigBytesWithPresence([]byte(out))
				if err != nil {
					t.Fatal(err)
				}
				for _, field := range []string{"bandwidth", "pps"} {
					if !presence.Has("resources.network." + field) {
						t.Fatalf("mode=%s lost %s: %s", mode, field, out)
					}
				}
				limits, err := cfg.Resources.Network.Limits()
				if err != nil || limits != tc.want {
					t.Fatalf("mode=%s limits=%+v err=%v, want %+v", mode, limits, err, tc.want)
				}
			}
		})
	}
}
