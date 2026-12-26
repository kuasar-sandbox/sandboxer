package sandboxfile

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/internal/diskpolicy"
)

// Observe all logical reads, including a ZIP reader scanning backwards. A
// small filesystem puts its superblock inside the usual 64 KiB scan window.
type guardedImage struct {
	*closeStream
	t         *testing.T
	minOffset uint64
}

func (s *guardedImage) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if off < s.minOffset {
		s.t.Fatalf("read at %d before metadata at %d", off, s.minOffset)
	}
	return s.Source.ReadAt(ctx, b, off)
}

func TestOpaqueImageEnvelope(t *testing.T) {
	const block = 4096
	raw := bytes.Repeat([]byte{0x42}, block) // no EROFS superblock
	meta := []byte(`{"Cmd":["/app"]}`)
	zip := legacyConfigZIP(t, meta)
	for _, tc := range []struct {
		name   string
		bytes  []byte
		floor  uint64
		config []byte
	}{
		{"bare", raw, block - 22, nil},
		{"flattened", append(bytes.Clone(raw), zip...), block, meta},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &guardedImage{&closeStream{Source: dataSource(t, tc.bytes)}, t, tc.floor}
			image, err := OpenImageEnvelope(t.Context(), s)
			if err != nil {
				t.Fatal(err)
			}
			if image.Payload.Size() != block || image.FullStream.Size() != uint64(len(tc.bytes)) || !bytes.Equal(image.ImageConfig, tc.config) {
				t.Fatalf("payload=%d full=%d config=%q", image.Payload.Size(), image.FullStream.Size(), image.ImageConfig)
			}
			if err = image.Close(); err != nil || s.closes != 1 {
				t.Fatalf("close count=%d err=%v", s.closes, err)
			}
			if _, err = OpenEROFSArtifact(t.Context(), &closeStream{Source: dataSource(t, tc.bytes)}); err == nil {
				t.Fatal("legacy KVM check skipped")
			}
		})
	}
	for _, b := range [][]byte{raw[:block-1], append(bytes.Clone(raw[:block-1]), zip...), append(bytes.Clone(raw), legacyConfigZIP(t, []byte("invalid"))...)} {
		s := &closeStream{Source: dataSource(t, b)}
		if _, err := OpenImageEnvelope(t.Context(), s); err == nil || s.closes != 1 {
			t.Fatalf("malformed envelope: close=%d err=%v", s.closes, err)
		}
	}
}

func TestOpaqueSandboxEnvelope(t *testing.T) {
	ctx := diskpolicy.WithOpaque(t.Context())
	src, err := BuildSource(dataSource(t, fakeEROFS()), []byte("{}"), erofsPortableBytes(t))
	if err != nil {
		t.Fatal(err)
	}
	direct := &guardedImage{&closeStream{Source: src}, t, 4096}
	if _, err := Open(ctx, direct); err == nil || !strings.Contains(err.Error(), "direct EROFS") || direct.closes != 1 {
		t.Fatalf("direct image closes=%d err=%v", direct.closes, err)
	}
	src, err = BuildSource(dataSource(t, make([]byte, 4096)), nil, livePortableBytes(t))
	if err != nil {
		t.Fatal(err)
	}
	upper := &guardedImage{&closeStream{Source: src}, t, 4096}
	root, err := Open(ctx, upper)
	if err != nil {
		t.Fatal(err)
	}
	if root.Payload.Size() != 4096 {
		t.Fatal("wrong upper capacity")
	}
	if _, err = OpenImageEnvelope(t.Context(), root.Payload); err == nil || upper.closes != 1 {
		t.Fatalf("accepted writable layer as root image: %v", err)
	}
}
