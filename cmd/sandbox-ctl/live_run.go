package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandbox"
)

func needsRunLive(cfg *config.SandboxConfig, roots ...string) bool {
	for _, raw := range artifact.KnownLiveRefs(cfg, roots...) {
		if strings.HasPrefix(raw, "live://") {
			return true
		}
	}
	return false
}

type liveInputFlags []live.Input

func (v *liveInputFlags) String() string {
	var names []string
	for _, input := range *v {
		name := input.Endpoint.String()
		if input.Source != "" {
			name = input.Source + "=" + name
		}
		names = append(names, name)
	}
	return strings.Join(names, ",")
}
func (v *liveInputFlags) Set(raw string) error {
	input, err := live.ParseInput(raw)
	if err != nil {
		return err
	}
	for _, old := range *v {
		if old.Source == input.Source {
			return fmt.Errorf("duplicate live source %q", input.Source)
		}
	}
	*v = append(*v, input)
	return nil
}

func prepareRunLive(ctx context.Context, storage *artifact.ProcessStorage, inputs []live.Input, enabled bool, mode, baseRoot, sandboxID, pathID string) (*artifact.LiveOwner, error) {
	pathID, err := sandbox.ResolvePathID(sandboxID, pathID)
	if err != nil {
		return nil, err
	}
	directory, err := filepath.Abs(filepath.Join(sandbox.DefaultBaseDir(baseRoot, pathID), "checkpoint"))
	if err != nil {
		return nil, err
	}
	files := map[int]*os.File{}
	for _, input := range inputs {
		if input.Endpoint.Network == "fd" && files[input.Endpoint.FD] == nil {
			files[input.Endpoint.FD] = os.NewFile(uintptr(input.Endpoint.FD), "live-source")
		}
	}
	// The CLI owns inherited originals; the SDK only borrows caller files.
	defer func() {
		for _, file := range files {
			if file != nil {
				file.Close()
			}
		}
	}()
	return storage.NewLiveOwner(ctx, artifact.LiveOptions{Directory: directory, Owner: sandboxID, Mode: mode, EnableCheckpoint: enabled, Inputs: inputs, Files: files})
}
