package live

import (
	"fmt"
	"net"
	"net/netip"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
)

// Endpoint is local routing information, never part of a live reference or
// authentication transcript. FD numbers must not be written into bindings.
type Endpoint struct {
	Network string
	Address string
	FD      int
}

type Input struct {
	Source   string
	Endpoint Endpoint
}

func ParseInput(raw string) (Input, error) {
	var input Input
	endpoint := raw
	if !strings.HasPrefix(raw, "uds:") && !strings.HasPrefix(raw, "tcp:") && !strings.HasPrefix(raw, "fd:") {
		var ok bool
		input.Source, endpoint, ok = strings.Cut(raw, "=")
		if !ok || !manifest.ValidLiveSourceName(input.Source) {
			return input, fmt.Errorf("live: invalid source name in %q", raw)
		}
	}
	var err error
	input.Endpoint, err = ParseEndpoint(endpoint)
	return input, err
}

func ParseEndpoint(raw string) (Endpoint, error) {
	bad := func() (Endpoint, error) {
		return Endpoint{}, fmt.Errorf("live: invalid endpoint %q; expected uds:/absolute/path, tcp:host:port or fd:N", raw)
	}
	scheme, value, ok := strings.Cut(raw, ":")
	if !ok || value == "" || strings.ContainsRune(value, 0) {
		return bad()
	}
	switch scheme {
	case "uds":
		if !filepath.IsAbs(value) {
			return bad()
		}
		if value != "/" {
			for _, component := range strings.Split(value[1:], "/") {
				if component == "" || component == "." || component == ".." {
					return bad()
				}
			}
		}
		return Endpoint{Network: "unix", Address: value}, nil
	case "tcp":
		host, port, err := net.SplitHostPort(value)
		if err != nil || host == "" || port == "" {
			return bad()
		}
		for _, c := range port {
			if c < '0' || c > '9' {
				return bad()
			}
		}
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return bad()
		}
		if ip, err := netip.ParseAddr(host); err == nil {
			host = ip.String()
		} else {
			if strings.ContainsAny(host, "/\\ \t\r\n[]") {
				return bad()
			}
			for _, c := range host {
				if c <= 0x20 || c >= 0x7f {
					return bad()
				}
			}
			host = strings.ToLower(host)
		}
		return Endpoint{Network: "tcp", Address: net.JoinHostPort(host, strconv.FormatUint(n, 10))}, nil
	case "fd":
		for _, c := range value {
			if c < '0' || c > '9' {
				return bad()
			}
		}
		n, err := strconv.ParseUint(value, 10, 31)
		if err != nil {
			return bad()
		}
		return Endpoint{Network: "fd", FD: int(n)}, nil
	default:
		return bad()
	}
}

func (e Endpoint) String() string {
	switch e.Network {
	case "unix":
		return "uds:" + e.Address
	case "tcp":
		return "tcp:" + e.Address
	case "fd":
		return "fd:" + strconv.Itoa(e.FD)
	default:
		return ""
	}
}

// GroupKey uses canonical spelling only. UDS symlinks and DNS/peer lookup never
// merge independent source contexts; absolute DNS trailing dots are preserved.
func (e Endpoint) GroupKey() (string, error) {
	normalized, err := ParseEndpoint(e.String())
	return normalized.String(), err
}
