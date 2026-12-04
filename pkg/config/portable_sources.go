package config

import (
	"errors"
	"path/filepath"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
)

// PortableDiskSourcePaths binds canonical local names to the trusted host
// graph used during assembly. It neither reads payloads nor changes the graph.
func PortableDiskSourcePaths(host *SandboxConfig, p *PortableSandboxConfig) (map[string]string, error) {
	if host == nil || p == nil || len(host.Boot.Disks) != len(p.Boot.Disks) {
		return nil, errors.New("assembled disk topology differs from host sources")
	}
	out := map[string]string{}
	add := func(raw, actual string) error {
		if raw == "" || raw == "self" {
			return nil
		}
		ref, err := manifest.ParseRef(raw)
		if err != nil {
			return err
		}
		if ref.Scheme != manifest.RefSchemeFile || ref.Location != "" {
			return nil
		}
		source, err := manifest.ParseRef(actual)
		if err != nil {
			return err
		}
		if source.Scheme != manifest.RefSchemeFile || source.Location != "" || !filepath.IsAbs(source.Path) {
			return errors.New("local assembly dependency requires an absolute host source")
		}
		if previous, ok := out[raw]; ok && previous != source.Path {
			return errors.New("ambiguous local assembly dependency")
		}
		out[raw] = source.Path
		return nil
	}
	roots := []RootConfig{host.Boot.Root}
	portable := []PortableRootConfig{p.Boot.Root}
	for i, d := range host.Boot.Disks {
		roots = append(roots, d.RootConfig)
		portable = append(portable, p.Boot.Disks[i].PortableRootConfig)
	}
	for i, r := range portable {
		h := roots[i]
		if err := add(r.Base, h.Base); err != nil {
			return nil, err
		}
		if len(r.BaseFromRefs) != len(h.BaseFromRefs) {
			return nil, errors.New("assembled lower topology differs from host sources")
		}
		for j, raw := range r.BaseFromRefs {
			if err := add(raw, h.BaseFromRefs[j]); err != nil {
				return nil, err
			}
		}
		if r.Overlay != nil && (r.Overlay.Base != "" || len(r.Overlay.BaseFromRefs) > 0) {
			if h.Overlay == nil {
				return nil, errors.New("assembled overlay differs from host sources")
			}
			if err := add(r.Overlay.Base, h.Overlay.Base); err != nil {
				return nil, err
			}
			if len(r.Overlay.BaseFromRefs) != len(h.Overlay.BaseFromRefs) {
				return nil, errors.New("assembled overlay lowers differ from host sources")
			}
			for j, raw := range r.Overlay.BaseFromRefs {
				if err := add(raw, h.Overlay.BaseFromRefs[j]); err != nil {
					return nil, err
				}
			}
		}
	}
	return out, nil
}
