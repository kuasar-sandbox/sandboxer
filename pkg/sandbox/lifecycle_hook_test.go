package sandbox

import (
	"encoding/json"
	"testing"

	"github.com/kuasar-sandbox/guest-runtime/pkg/guestabi/proto"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
)

func TestLifecycleHookLaunchAndMaterialization(t *testing.T) {
	image := &ImageConfig{Cmd: []string{"/app"}}
	for _, main := range []bool{false, true} {
		for _, plugin := range []bool{false, true} {
			cfg := &config.SandboxConfig{Launch: config.LaunchConfig{LifecycleHook: main, Plugin: []config.PluginConfig{{Exec: "/plugin", LifecycleHook: plugin}, {Exec: "/other"}}}}
			if err := MaterializeImageDefaults(cfg, image); err != nil {
				t.Fatal(err)
			}
			spec, err := MergeLaunch(image, cfg.Launch)
			if err != nil {
				t.Fatal(err)
			}
			spec.Plugins, err = toProtoPlugins(cfg.Launch.Plugin)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(spec)
			if err != nil {
				t.Fatal(err)
			}
			var wire proto.LaunchSpec
			if err := json.Unmarshal(raw, &wire); err != nil {
				t.Fatal(err)
			}
			if wire.LifecycleHook != main || wire.Plugins[0].LifecycleHook != plugin || wire.Plugins[1].LifecycleHook {
				t.Fatalf("unexpected policy on wire: %s", raw)
			}
		}
	}
}
