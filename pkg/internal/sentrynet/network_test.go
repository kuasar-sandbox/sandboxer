package sentrynet

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
)

func TestIdentity(t *testing.T) {
	const m = "02:00:00:00:00:ab"
	for _, pair := range [][2]string{{m, ""}, {"", m}, {"02-00-00-00-00-AB", m}} {
		if got, err := resolveMAC(pair[0], pair[1]); err != nil || got != m {
			t.Fatalf("%v: %q %v", pair, got, err)
		}
	}
	for _, s := range []string{"", "00:00:00:00:00:00", "01:00:00:00:00:ab", "02:00:00:00:00:ab:cd:fe", "bad"} {
		if _, err := resolveMAC("", s); err == nil {
			t.Errorf("accepted MAC %q", s)
		}
	}
	if _, err := resolveMAC(m, "02:00:00:00:00:bb"); err == nil {
		t.Fatal("replaced MAC")
	}
	var n config.NetworkConfig
	if err := ValidateDevice(n, config.NetworkQoSConfig{}); err != nil {
		t.Fatal(err)
	}
	if Guest(n) != nil {
		t.Fatal("unexpected guest network")
	}
	n.TapFD = &config.TapFDConfig{Socket: "/tmp/provider"}
	if err := ValidateDevice(n, config.NetworkQoSConfig{}); err != nil {
		t.Fatal(err)
	}
	if err := ValidateDevice(n, config.NetworkQoSConfig{Bandwidth: "1MiB"}); err == nil {
		t.Fatal("accepted virtio limits")
	}
	n.IP = "169.254.7.2/32"
	n.Nexthop = "169.254.7.1"
	n.MTU = 1400
	n.Hostname = "restored"
	if got := Guest(n); got == nil || *got != (proto.NetworkSpec{Hostname: n.Hostname}) {
		t.Fatalf("unexpected guest request %+v", got)
	}
	if got := Identity(n, m); got != "169.254.7.2/32,02:00:00:00:00:ab,169.254.7.1,1400" {
		t.Fatal(got)
	}
	for _, ip := range []string{"", n.IP, "169.254.7.2"} {
		if err := ValidateLaunch(n, ip); err != nil {
			t.Errorf("%q: %v", ip, err)
		}
	}
	for _, ip := range []string{"169.254.7.3", "169.254.7.2/24", "::1", "invalid"} {
		if err := ValidateLaunch(n, ip); err == nil {
			t.Errorf("accepted provider IP %q", ip)
		}
	}
	for name, mutate := range map[string]func(*config.NetworkConfig){
		"device":       func(c *config.NetworkConfig) { c.Interface = "eth1" },
		"prefix":       func(c *config.NetworkConfig) { c.IP = "192.0.2.2" },
		"v6":           func(c *config.NetworkConfig) { c.IP = "::1/128" },
		"reserved":     func(c *config.NetworkConfig) { c.IP = "240.1.2.3/24" },
		"multicast":    func(c *config.NetworkConfig) { c.IP = "224.0.0.1/24" },
		"loopback":     func(c *config.NetworkConfig) { c.Nexthop = "127.0.0.1" },
		"no gateway":   func(c *config.NetworkConfig) { c.Nexthop = "" },
		"same gateway": func(c *config.NetworkConfig) { c.Nexthop = "169.254.7.2" },
		"no mtu":       func(c *config.NetworkConfig) { c.MTU = 0 },
		"jumbo":        func(c *config.NetworkConfig) { c.MTU = 9001 },
		"hostname":     func(c *config.NetworkConfig) { c.Hostname = strings.Repeat("a", 65) },
		"nul":          func(c *config.NetworkConfig) { c.Hostname = "hello\x00" },
	} {
		bad := n
		mutate(&bad)
		if err := ValidateLaunch(bad, ""); err == nil {
			t.Error("accepted", name)
		}
	}
}

func TestActivate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lost := errors.New("lost acknowledgement")
	calls := 0
	portUp := func(context.Context) error { calls++; return lost }
	if err := Activate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := Activate(ctx, portUp); !errors.Is(err, lost) {
		t.Fatal(err)
	}
	if err := Activate(ctx, func(context.Context) error { cancel(); return nil }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := Activate(ctx, portUp); !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("%v calls=%d", err, calls)
	}
}

func TestHostnameWithoutTAP(t *testing.T) {
	n := config.NetworkConfig{Hostname: strings.Repeat("x", 64)}
	if err := ValidateDevice(n, config.NetworkQoSConfig{}); err != nil {
		t.Fatal(err)
	}
	if err := ValidateLaunch(n, ""); err != nil {
		t.Fatal(err)
	}
	if got := Guest(n); Enabled(n) || got == nil || *got != (proto.NetworkSpec{Hostname: n.Hostname}) {
		t.Fatalf("expected just the UTS hostname, got %+v", got)
	}
	for _, bad := range []string{n.Hostname + "x", "host\x00name"} {
		n.Hostname = bad
		if ValidateDevice(n, config.NetworkQoSConfig{}) == nil || ValidateLaunch(n, "") == nil {
			t.Errorf("accepted invalid hostname %q", bad)
		}
	}
	n = config.NetworkConfig{Hostname: "host", IP: "192.0.2.3/24"}
	if ValidateDevice(n, config.NetworkQoSConfig{}) == nil {
		t.Fatal("accepted link settings without TAP")
	}
}
