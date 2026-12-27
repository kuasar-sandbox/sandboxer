// Package sentrynet implements the private single-NIC contract between
// Sandboxer and the project's Sentry. It never allocates or publishes ports.
package sentrynet

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/proto"
	"github.com/kuasar-sandbox/sandboxer/pkg/tapfd"
)

func Enabled(n config.NetworkConfig) bool { return n.TAP != "" || n.TapFD != nil }

func mac(value string) (string, error) {
	a, err := net.ParseMAC(value)
	if err != nil || len(a) != 6 || a[0]&1 != 0 || a.String() == "00:00:00:00:00:00" {
		return "", errors.New("gvisor: require a unicast Ethernet MAC")
	}
	return a.String(), nil
}

// ValidateDevice runs before the SDK has a LaunchSpec.
func ValidateDevice(n config.NetworkConfig, qos config.NetworkQoSConfig) error {
	if err := n.ValidateSentryHostname(); err != nil {
		return err
	}
	limits, err := qos.Limits()
	if err != nil {
		return err
	}
	if limits != (config.NetworkQoSLimits{}) {
		return errors.New("gvisor: resources.network requires virtio-net")
	}
	if n.TAP != "" && n.TapFD != nil {
		return errors.New("gvisor: choose either tap or tapfd")
	}
	if !Enabled(n) && n != (config.NetworkConfig{Hostname: n.Hostname}) {
		return errors.New("gvisor: network requires tap or tapfd")
	}
	if n.TAP != "" || n.MAC != "" {
		_, err = mac(n.MAC)
	}
	return err
}

// Acquire binds L2 only. The provider may supply a missing MAC, but must
// never replace a configured identity. The caller owns the returned queue.
func Acquire(ctx context.Context, n config.NetworkConfig) (*os.File, tapfd.Metadata, error) {
	f, m, err := tapfd.AcquireEthernet(ctx, n)
	if err != nil {
		return nil, tapfd.Metadata{}, fmt.Errorf("gvisor: acquire Ethernet: %w", err)
	}
	m.MAC, err = resolveMAC(n.MAC, m.MAC)
	if err != nil {
		f.Close()
		return nil, tapfd.Metadata{}, err
	}
	return f, m, nil
}

func resolveMAC(configured, assigned string) (string, error) {
	if assigned == "" {
		return mac(configured)
	}
	got, err := mac(assigned)
	if err != nil {
		return "", err
	}
	if configured != "" {
		want, err := mac(configured)
		if err != nil || want != got {
			return "", errors.New("gvisor: provider MAC differs from network.mac")
		}
	}
	return got, nil
}

func unicast(a netip.Addr) bool {
	return a.Is4() && a.As4()[0] > 0 && a.As4()[0] < 224 && !a.IsLoopback()
}

// ValidateLaunch checks both a provider's optional bare IP / CIDR and the
// requested identity. runsc compares this identity to the checkpoint.
func ValidateLaunch(n config.NetworkConfig, providerIP string) error {
	if err := n.ValidateSentryHostname(); err != nil {
		return err
	}
	if !Enabled(n) {
		return nil
	}
	if n.Interface != "" && n.Interface != "eth0" {
		return errors.New("gvisor: network.interface must be eth0")
	}
	p, err := netip.ParsePrefix(n.IP)
	if err != nil || !unicast(p.Addr()) {
		return errors.New("gvisor: network.ip must be static unicast IPv4 CIDR")
	}
	if providerIP != "" && providerIP != p.Addr().String() && providerIP != p.String() {
		return errors.New("gvisor: provider IP differs from network.ip")
	}
	gw, err := netip.ParseAddr(n.Nexthop)
	if err != nil || !unicast(gw) || p.Addr() == gw {
		return errors.New("gvisor: require a distinct IPv4 network.nexthop")
	}
	if n.MTU < 576 || n.MTU > 9000 {
		return errors.New("gvisor: network.mtu must be 576..9000")
	}
	return nil
}

func Identity(n config.NetworkConfig, mac string) string {
	return fmt.Sprintf("%s,%s,%s,%d", n.IP, mac, n.Nexthop, n.MTU)
}

// Guest carries only UTS configuration. Sentry owns links, routes and sockets.
func Guest(n config.NetworkConfig) *proto.NetworkSpec {
	if n.Hostname == "" {
		return nil
	}
	return &proto.NetworkSpec{Hostname: n.Hostname}
}

// Activate is synchronous. A failed or ambiguous port-up must abort the target
// before sandbox-init can run a network-dependent hook.
func Activate(ctx context.Context, ready func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if ready != nil {
		if err := ready(ctx); err != nil {
			return fmt.Errorf("gvisor: activate network: %w", err)
		}
	}
	return ctx.Err()
}
