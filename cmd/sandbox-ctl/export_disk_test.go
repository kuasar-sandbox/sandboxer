package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	manifestcrypto "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

func TestPublishDiskCLIProducesBindableJSON(t *testing.T) {
	ctx := context.Background()
	t.Setenv(config.ManifestConfigEnv, "")
	t.Setenv("MANIFEST_KEY", strings.Repeat("2d", 32))
	dir, out := t.TempDir(), t.TempDir()
	manifestFile := filepath.Join(dir, "manifest.yaml")
	if err := os.WriteFile(manifestFile, []byte("manifest: {write_generation: G1}\ncrypto: {chunk: aes, manifest: aes, local: off}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	sink := snapshot.NewFileSink(dir, "A", nil, false, nil)
	defer sink.Close()
	body := bytes.Repeat([]byte("work"), 1024)
	layer, _, err := sink.AbsorbOverlay(ctx, bytes.NewReader(body), nil)
	if err != nil {
		t.Fatal(err)
	}
	c := testRunFromPortable(t)
	c.Boot.Root = config.PortableRootConfig{Base: "self"}
	c.Boot.Disks = []config.PortableDiskConfig{{Name: "work", PortableRootConfig: config.PortableRootConfig{Base: layer}}}
	c.Mounts = []config.MountConfig{{Type: "disk", Source: "work", Target: "/data"}}
	e, path, err := sink.AbsorbSandbox(ctx, runFromLogical(t, c))
	if err != nil {
		t.Fatal(err)
	}
	if err = sink.CommitSandbox(ctx, e, path); err != nil {
		t.Fatal(err)
	}
	args := []string{"--source-dir", dir, "--disk", "work", "--output", out, "--manifest-config", manifestFile}
	rc, stdout, stderr := captureInfoOutput(t, func() int { return publishCmd(append(slices.Clone(args), e)) })
	if rc != 0 {
		t.Fatalf("export rc %d stderr %s", rc, stderr)
	}
	var localResult struct {
		Disk json.RawMessage `json:"disk"`
	}
	if err = json.Unmarshal([]byte(stdout), &localResult); err != nil {
		t.Fatal(err)
	}
	spec, err := config.ParseCapturedDisk(localResult.Disk, out)
	if err != nil {
		t.Fatal(err)
	}
	r, err := manifest.ParseRef(spec.Base)
	if err != nil || !filepath.IsAbs(r.Path) || strings.Contains(stdout, out) || r.DigestScheme != "digest" || filepath.Ext(r.Path) != ".overlay" || *spec.Size != int64(len(body)) {
		t.Fatalf("output %q: %v", stdout, err)
	}
	namedDir := filepath.Join(t.TempDir(), "named")
	namedArgs := []string{"--manifest-config", manifestFile, "--source-dir", dir, "--disk", "work", "--to-ref-location", "named=file://" + namedDir}
	rc, stdout, stderr = captureInfoOutput(t, func() int { return publishCmd(append(slices.Clone(namedArgs), e)) })
	if rc != 0 {
		t.Fatalf("named export rc %d stderr %s", rc, stderr)
	}
	var namedEnvelope struct {
		Disk artifact.DiskV1 `json:"disk"`
	}
	if err = json.Unmarshal([]byte(stdout), &namedEnvelope); err != nil {
		t.Fatal(err)
	}
	namedRef, err := manifest.ParseRef(namedEnvelope.Disk.Base)
	if err != nil || namedRef.Location != "named" || namedRef.DigestScheme != "hmac" || namedRef.Scheme != manifest.RefSchemeFile || filepath.IsAbs(namedRef.Path) || !strings.HasSuffix(namedRef.Path, ".overlay") {
		t.Fatalf("named output %q: %v", stdout, err)
	}
	if _, err := os.Stat(filepath.Join(namedDir, namedRef.Path)); err != nil {
		t.Fatalf("named output file missing: %v", err)
	}
	rc, stdout, stderr = captureInfoOutput(t, func() int { return publishCmd(append(slices.Clone(namedArgs), "--json", e)) })
	if rc != 0 {
		t.Fatalf("named JSON export rc=%d stderr=%s", rc, stderr)
	}
	var namedResult struct {
		Disk artifact.DiskV1 `json:"disk"`
		artifact.DiskReport
	}
	if err := json.Unmarshal([]byte(stdout), &namedResult); err != nil {
		t.Fatal(err)
	}
	if err := namedResult.DiskReport.Validate(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(namedResult.DiskRefs, []string{namedResult.Disk.Base}) || len(namedResult.RemovedRefs) != 0 {
		t.Fatalf("named upload report lost the selected disk delta: %s", stdout)
	}
	rc, stdout, _ = captureInfoOutput(t, func() int { return publishCmd(append(slices.Clone(args), "--resume=false", e)) })
	if rc != 2 || stdout != "" {
		t.Fatalf("accepted live option: rc=%d stdout=%q", rc, stdout)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	storage, err := newCLIStorage(&config.ManifestConfig{Crypto: manifestcrypto.Config{Chunk: "aes", Manifest: "aes"}})
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	locations := config.RefLocations{"named": namedDir}
	path, err = locations.ResolveFile(namedRef, "")
	if err != nil {
		t.Fatal(err)
	}
	stream, err := storage.OpenFileWithLocations(ctx, path, namedRef, locations)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	got := make([]byte, len(body))
	n, err := stream.ReadAt(ctx, got, 0)
	if n != len(body) || err != nil && !errors.Is(err, io.EOF) || !bytes.Equal(got, body) {
		t.Fatalf("named export lost data after source removal: read=%d err=%v", n, err)
	}
}

func TestPublishDiskCLIRetainsPublishedGraphWithoutManifestConfig(t *testing.T) {
	t.Setenv(config.ManifestConfigEnv, "")
	t.Setenv("MANIFEST_KEY", "")
	dir := t.TempDir()
	sink := snapshot.NewFileSink(dir, "source", nil, false, nil)
	defer sink.Close()
	c := testRunFromPortable(t)
	c.Version = 2
	c.Boot.Root = config.PortableRootConfig{Base: "self"}
	c.Boot.DiskCapabilities = &config.DiskCapabilities{SlotV1: true}
	base := "manifest://" + strings.Repeat("a", 64)
	parents := []string{"file://parent.bundle@manifest:" + strings.Repeat("b", 64) + "@location:offline"}
	c.Boot.Disks = []config.PortableDiskConfig{{
		Name: "work", PureBlock: true, Slot: &config.DiskSlotConfig{},
		Binding:            &config.SlotBinding{ID: "binding", SourceID: "source", SizeBytes: 4096},
		PortableRootConfig: config.PortableRootConfig{Base: base, BaseFromRefs: parents},
	}}
	c.Mounts = []config.MountConfig{{Type: "disk", Source: "work", Target: "/data"}}
	ctx := context.Background()
	ref, path, err := sink.AbsorbSandbox(ctx, runFromLogical(t, c))
	if err != nil {
		t.Fatal(err)
	}
	if err = sink.CommitSandbox(ctx, ref, path); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"local", "store", "named"} {
		args := []string{"--source-dir", dir, "--disk", "work"}
		output := filepath.Join(t.TempDir(), "unused")
		switch mode {
		case "store":
		case "named":
			args = append(args, "--to-ref-location", "target=file://"+output)
		default:
			args = append(args, "--output", output)
		}
		rc, stdout, stderr := captureInfoOutput(t, func() int { return publishCmd(append(slices.Clone(args), ref)) })
		if rc != 0 {
			t.Fatalf("mode=%s: export rc %d stderr %s", mode, rc, stderr)
		}
		var envelope struct {
			Disk artifact.DiskV1 `json:"disk"`
		}
		if err = json.Unmarshal([]byte(stdout), &envelope); err != nil {
			t.Fatal(err)
		}
		spec := envelope.Disk
		if spec.Base != base || !slices.Equal(spec.BaseFromRefs, parents) || spec.Size == nil || *spec.Size != 4096 {
			t.Fatalf("published graph changed: %s", stdout)
		}
		if _, err := os.Stat(output); !os.IsNotExist(err) {
			t.Fatalf("all-retained graph created output: %v", err)
		}
		rc, stdout, stderr = captureInfoOutput(t, func() int { return publishCmd(append(slices.Clone(args), "--json", ref)) })
		if rc != 0 {
			t.Fatalf("mode=%s JSON: rc=%d stderr=%s", mode, rc, stderr)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal([]byte(stdout), &fields); err != nil {
			t.Fatal(err)
		}

		var reported struct {
			Disk artifact.DiskV1 `json:"disk"`
			artifact.DiskReport
		}
		if err := json.Unmarshal([]byte(stdout), &reported); err != nil {
			t.Fatal(err)
		}
		if err := reported.DiskReport.Validate(); err != nil {
			t.Fatal(err)
		}
		wantRefs := append([]string{base}, parents...)
		slices.Sort(wantRefs)
		if len(fields) != 4 || fields["diskRef"] != nil || reported.Disk.Base != base || !slices.Equal(reported.Disk.BaseFromRefs, parents) || !slices.Equal(reported.DiskRefs, wantRefs) || len(reported.RemovedRefs) != 0 {
			t.Fatalf("upload disk report differs from retained graph: %s", stdout)
		}
		if _, err := os.Stat(output); !os.IsNotExist(err) {
			t.Fatalf("reported all-retained graph created output: %v", err)
		}
	}
}

func TestPublishDiskCLIRejectsInvalidNamedDestinationBeforeIO(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	output := filepath.Join(dir, "output")
	input := filepath.Join(dir, "input")
	offline := []string{"--disk", "work", "--manifest-config", filepath.Join(dir, "missing.yaml")}
	for _, tc := range []struct {
		name         string
		args         []string
		target, want string
	}{
		{"with-output", append(slices.Clone(offline), "--output", output), "result=file://" + target, "one target"},
		{"live", []string{"--sandbox-id", "live"}, "result=file://" + target, "flag provided but not defined"},
		{"checkpoint", append(slices.Clone(offline), "--checkpoint", "saved"), "result=file://" + target, "flag provided but not defined"},
		{"upload", append(slices.Clone(offline), "--upload=false"), "result=file://" + target, "flag provided but not defined"},
		{"mode", append(slices.Clone(offline), "--mode", "invalid"), "result=file://" + target, "mode must be local or bundle"},
		{"resume", append(slices.Clone(offline), "--resume=false"), "result=file://" + target, "flag provided but not defined"},
		{"rewrite", append(slices.Clone(offline), "--skip-verify-ref=false"), "result=file://" + target, "do not accept rewrite"},
		{"empty", offline, "", "target cannot be empty"},
		{"invalid-name", offline, "bad/name=file://" + target, "ref location"},
		{"relative-path", offline, "result=file:relative", "URI must be file:///absolute/path"},
		{"remote-host", offline, "result=file://host/dir", "URI must be file:///absolute/path"},
		{"input-conflict", append(slices.Clone(offline), "--ref-location", "result=file://"+input), "result=file://" + target, "conflicts with input ref location"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := append(slices.Clone(tc.args), "--to-ref-location", tc.target, "file:///missing.sandbox")
			rc, stdout, stderr := captureInfoOutput(t, func() int { return publishCmd(args) })
			if rc != 2 || stdout != "" || !strings.Contains(stderr, tc.want) {
				t.Fatalf("rc=%d stdout=%q stderr=%q want %q", rc, stdout, stderr, tc.want)
			}
			for _, path := range []string{target, output, input} {
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Fatalf("invalid publication touched %s: %v", path, err)
				}
			}
		})
	}
}

func TestPublishRetainedDiskIgnoresUnusedStoreConfig(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "frozen.disk.json")
	ref := "manifest://" + strings.Repeat("a", 64)
	size := int64(4096)
	data, err := json.Marshal(config.DiskV1{Kind: "disk", Version: 1, Size: &size, Base: ref})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(input, data, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MANIFEST_CONFIG", filepath.Join(dir, "missing.yaml"))
	destination := filepath.Join(dir, "unused")
	for _, args := range [][]string{{input}, {"--output", destination, input}} {
		code, stdout, stderr := captureInfoOutput(t, func() int { return publishCmd(args) })
		if code != 0 || !strings.Contains(stdout, ref) || !strings.Contains(stdout, `"removedRefs":[]`) {
			t.Fatalf("exit %d %s %s", code, stdout, stderr)
		}
	}
	if _, err := os.Stat(destination); !os.IsNotExist(err) {
		t.Fatalf("created retained-only target: %v", err)
	}
}
