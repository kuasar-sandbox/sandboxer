package sandbox

import (
	"strings"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
)

func TestCHCommandNetworkQoS(t *testing.T) {
	pps := uint64(100000)
	zero := uint64(0)
	for _, policy := range []struct {
		name           string
		config         config.NetworkQoSConfig
		bandwidth, pps string
	}{
		{"omitted", config.NetworkQoSConfig{}, "", ""},
		{"zero", config.NetworkQoSConfig{Bandwidth: "0", PPS: &zero}, "", ""},
		{"bandwidth", config.NetworkQoSConfig{Bandwidth: "100MiB"}, "104857600", ""},
		{"pps", config.NetworkQoSConfig{PPS: &pps}, "", "100000"},
		{"both", config.NetworkQoSConfig{Bandwidth: "1KiB", PPS: &pps}, "1024", "100000"},
	} {
		for _, backend := range []string{"tap", "tapfd", "none"} {
			t.Run(policy.name+"/"+backend, func(t *testing.T) {
				cfg := makeMinimalCfg()
				cfg.Resources.Network = policy.config
				fd := 0
				switch backend {
				case "tapfd":
					cfg.Network = config.NetworkConfig{TapFD: &config.TapFDConfig{Exec: []string{"helper"}}}
					fd = 5
				case "none":
					cfg.Network = config.NetworkConfig{}
				}
				args, err := CHCommand(cfg, nil, "/c", "/v", "/k", "/r", "/u", "off", fd, "02:00:00:00:80:01")
				if err != nil {
					t.Fatal(err)
				}
				netArg := ""
				for i, arg := range args {
					if arg == "--net" {
						netArg = args[i+1]
					}
				}
				if backend == "none" {
					if netArg != "" {
						t.Fatalf("policy created NIC: %s", netArg)
					}
					return
				}
				if netArg == "" {
					t.Fatal("network backend lost")
				}
				options := map[string]string{}
				for _, part := range strings.Split(netArg, ",") {
					key, value, ok := strings.Cut(part, "=")
					if !ok {
						t.Fatalf("malformed --net option %q", part)
					}
					if _, duplicate := options[key]; duplicate {
						t.Fatalf("duplicate --net option %s", key)
					}
					options[key] = value
				}
				if options["mac"] != "02:00:00:00:80:01" || options["iommu"] != "off" {
					t.Fatalf("device identity changed: %s", netArg)
				}
				if backend == "tap" && options["tap"] != "tap0" {
					t.Fatalf("named TAP lost: %s", netArg)
				}
				if backend == "tapfd" && (options["fd"] != "5" || options["id"] != "_net0") {
					t.Fatalf("TAP FD lost: %s", netArg)
				}
				for prefix, size := range map[string]string{"bw": policy.bandwidth, "ops": policy.pps} {
					if size == "" {
						for _, suffix := range []string{"size", "one_time_burst", "refill_time"} {
							if _, exists := options[prefix+"_"+suffix]; exists {
								t.Fatalf("unrestricted dimension emitted: %s", netArg)
							}
						}
					} else if options[prefix+"_size"] != size || options[prefix+"_one_time_burst"] != "0" || options[prefix+"_refill_time"] != "1000" {
						t.Fatalf("incorrect %s bucket: %s", prefix, netArg)
					}
				}
			})
		}
	}
}

func TestCHCommandRejectsInvalidNetworkQoSWithoutNIC(t *testing.T) {
	cfg := makeMinimalCfg()
	cfg.Network = config.NetworkConfig{}
	cfg.Resources.Network.Bandwidth = "invalid"
	if _, err := CHCommand(cfg, nil, "/c", "/v", "/k", "/r", "/u", "off", 0, ""); err == nil || !strings.Contains(err.Error(), "resources.network.bandwidth") {
		t.Fatalf("invalid network policy ignored without a NIC: %v", err)
	}
}
