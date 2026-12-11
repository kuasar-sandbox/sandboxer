package artifact

import (
	"errors"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
)

// KnownLiveRefs collects the already-known root/disk inputs. It never opens an
// E/S to discover dependencies after a connected FD has been transferred.
func KnownLiveRefs(cfg *config.SandboxConfig, roots ...string) []string {
	refs := append([]string(nil), roots...)
	if cfg == nil {
		return refs
	}
	add := func(r config.RootConfig) {
		refs = append(refs, r.Base, r.DiffTemplate)
		refs = append(refs, r.BaseFromRefs...)
		if r.Overlay != nil {
			refs = append(refs, r.Overlay.Base, r.Overlay.DiffTemplate)
			refs = append(refs, r.Overlay.BaseFromRefs...)
		}
	}
	add(cfg.Boot.Root)
	for _, d := range cfg.Boot.Disks {
		add(d.RootConfig)
		if d.Disk != nil {
			refs = append(refs, d.Disk.Base, d.Disk.DiffTemplate)
			refs = append(refs, d.Disk.BaseFromRefs...)
		}
	}
	return refs
}

func validateRequiredLiveRefs(inputs []live.Input, inventory, required []string) error {
	fd := map[string]bool{}
	for _, input := range inputs {
		fd[input.Source] = input.Endpoint.Network == "fd"
	}
	known := map[string]manifest.Ref{}
	for _, raw := range inventory {
		ref, err := manifest.ParseRef(raw)
		if err != nil || ref.Scheme != manifest.RefSchemeLive {
			return errors.New("invalid Live inventory")
		}
		key := ref.Source + "\x00" + ref.Path
		if prior, ok := known[key]; ok && prior.String() != ref.String() {
			return errors.New("conflicting Live inventory constraints")
		}
		known[key] = ref
	}
	for _, raw := range required {
		if raw == "" {
			continue
		}
		ref, err := manifest.ParseRef(raw)
		if err != nil || ref.Scheme != manifest.RefSchemeLive {
			continue
		}
		if !fd[ref.Source] {
			continue
		}
		supplied, ok := known[ref.Source+"\x00"+ref.Path]
		if !ok || ref.DigestScheme != "" && (ref.DigestScheme != supplied.DigestScheme || ref.Digest != supplied.Digest) {
			return errors.New("Live fd inventory is missing a required root/disk reference or its integrity constraint")
		}
	}
	return nil
}
