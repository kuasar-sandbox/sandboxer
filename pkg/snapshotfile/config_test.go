package snapshotfile

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/readerr"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tailzip"
)

type configReadStream struct {
	sparse.Source
	forbiddenStart, forbiddenEnd uint64
	readBytes                    int
}

func (s *configReadStream) Close() error { return nil }
func (s *configReadStream) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if off < s.forbiddenEnd && off+uint64(len(b)) > s.forbiddenStart {
		return 0, readerr.Mark(errors.New("read outside allowed region"), false)
	}
	s.readBytes += len(b)
	return s.Source.ReadAt(ctx, b, off)
}

func TestReadConfigSkipsMemoryAndExecutionBodies(t *testing.T) {
	memory := sparse.Dense(bytes.NewReader(make([]byte, 4096)), 4096)
	configBody := []byte(`{"state":"` + string(bytes.Repeat([]byte{'x'}, 1<<20)) + `"}`)
	source, err := BuildSource(memory, configBody, configBody, []byte("version: 1\n"))
	if err != nil {
		t.Fatal(err)
	}
	// The forbidden interval spans config.json's complete body. Other headers
	// must still be validated without reading any bytes from that body.
	start := uint64(4096 + localHeaderSize + len(ConfigJSONName))
	stream := &configReadStream{Source: source, forbiddenStart: start, forbiddenEnd: start + uint64(len(configBody))}
	got, err := ReadConfig(context.Background(), stream)
	if err != nil || string(got) != "version: 1\n" {
		t.Fatalf("config read: %q %v", got, err)
	}
	t.Logf("ReadConfig: %d bytes read; memory and two %d-byte execution bodies excluded", stream.readBytes, len(configBody))
	if stream.readBytes > 1024 {
		t.Fatalf("read %d bytes for tiny keep metadata", stream.readBytes)
	}
}

func TestReadConfigRejectsMalformedHeaderAndCRC(t *testing.T) {
	tail, err := BuildZIP([]byte("{}"), []byte("{}"), []byte("version: 1\n"))
	if err != nil {
		t.Fatal(err)
	}
	for _, mutation := range []string{"crc", "local", "count", "central"} {
		t.Run(mutation, func(t *testing.T) {
			body := append(make([]byte, 4096), tail...)
			switch mutation {
			case "crc":
				body[4096+30+len(ConfigJSONName)+2+30+len(StateJSONName)+2+30+len(SnapshotCfgName)] ^= 1
			case "local":
				body[4096+4] ^= 1
			case "count":
				binary.LittleEndian.PutUint16(body[len(body)-12:], 2)
			case "central":
				body[len(body)-22-46-len(SnapshotCfgName)+8] = 1
			}
			s := &configReadStream{Source: sparse.Dense(bytes.NewReader(body), uint64(len(body)))}
			if _, err := ReadConfig(context.Background(), s); err == nil {
				t.Fatal("malformed metadata accepted")
			}
		})
	}
}

func TestReadExecutorConfigChecksCRCAndSkipsStateAndPages(t *testing.T) {
	config := []byte(`{"build":"test"}`)
	state := append([]byte("{}"), bytes.Repeat([]byte(" "), 1<<20)...)
	tail, err := BuildZIP(config, state, []byte("version: 1\n"))
	if err != nil {
		t.Fatal(err)
	}
	const pages = 4096
	raw := append(make([]byte, pages), tail...)
	start := pages + localHeaderSize + len(ConfigJSONName)
	stateStart := start + len(config) + localHeaderSize + len(StateJSONName)
	src, err := sparse.NewSource(bytes.NewReader(raw), uint64(len(raw)), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, span := range [][2]int{{0, pages}, {stateStart, stateStart + len(state)}} {
		stream := &configReadStream{Source: src, forbiddenStart: uint64(span[0]), forbiddenEnd: uint64(span[1])}
		got, err := ReadExecutorConfig(t.Context(), stream)
		if err != nil || !bytes.Equal(got, config) || stream.readBytes > 1024 {
			t.Fatalf("config=%q, read=%d, err=%v", got, stream.readBytes, err)
		}
	}
	raw[start] ^= 1
	stream := &configReadStream{Source: src}
	if _, err := ReadExecutorConfig(t.Context(), stream); err == nil {
		t.Fatal("accepted corrupt execution metadata")
	}
	if _, err := ReadConfig(t.Context(), stream); err != nil {
		t.Fatalf("ordinary metadata inspection read config.json: %v", err)
	}
}

// Measure bounded metadata reads across very different execution-tail sizes.
// Setup is excluded; no guest runs or freeze intervals are measured here.
func BenchmarkReadConfigMetadata(b *testing.B) {
	for _, size := range []int{1024, 1 << 20, 8 << 20} {
		b.Run(fmt.Sprintf("state-%dKiB", size/1024), func(b *testing.B) {
			memory := sparse.Dense(bytes.NewReader(make([]byte, 4096)), 4096)
			body := []byte(`{"state":"` + string(bytes.Repeat([]byte{'x'}, size)) + `"}`)
			source, err := BuildSource(memory, body, body, []byte("version: 1\n"))
			if err != nil {
				b.Fatal(err)
			}
			start := uint64(4096 + localHeaderSize + len(ConfigJSONName))
			stream := &configReadStream{Source: source, forbiddenStart: start, forbiddenEnd: start + uint64(len(body))}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := ReadConfig(context.Background(), stream); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(stream.readBytes)/float64(b.N), "read-B/op")
		})
	}
}

func TestClaimsSnapshotDoesNotReadMemoryOrExecutionBodies(t *testing.T) {
	b := bytes.Repeat([]byte("m"), 4096)
	copy(b, MemoryCheckpointName)
	memory := sparse.Dense(bytes.NewReader(b), uint64(len(b)))
	bare := &configReadStream{Source: memory, forbiddenEnd: 4096 - 22}
	if ok, err := ClaimsSnapshot(t.Context(), bare); err != nil || ok || bare.readBytes != 22 {
		t.Fatalf("bare memory: claim=%v read=%d err=%v", ok, bare.readBytes, err)
	}
	bare.forbiddenEnd = 4096
	if _, err := ClaimsSnapshot(t.Context(), bare); err == nil {
		t.Fatal("footer I/O error accepted as bare memory")
	}
	body := append([]byte("{}"), bytes.Repeat([]byte(" "), 1<<20)...)
	src, err := BuildSource(memory, body, body, []byte("version: 1\n"))
	if err != nil {
		t.Fatal(err)
	}
	wrapped := &configReadStream{Source: src, forbiddenEnd: 4096 + 2*uint64(len(body))}
	if ok, err := ClaimsSnapshot(t.Context(), wrapped); err != nil || !ok || wrapped.readBytes > 1024 {
		t.Fatalf("Snapshot: claim=%v read=%d err=%v", ok, wrapped.readBytes, err)
	}
	wrapped.forbiddenStart = src.Size() - eocdSize - 1
	wrapped.forbiddenEnd = src.Size() - eocdSize
	if _, err := ClaimsSnapshot(t.Context(), wrapped); err == nil {
		t.Fatal("directory I/O error accepted as bare memory")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ClaimsSnapshot(ctx, wrapped); !errors.Is(err, context.Canceled) {
		t.Fatalf("probe cancellation: %v", err)
	}
}

func TestClaimsSnapshotIgnoresUnrelatedZIP(t *testing.T) {
	for _, count := range []int{1, 3, 4, 64, 65} {
		entries := make([]tailzip.Entry, count)
		for i := range entries {
			entries[i] = tailzip.Entry{Name: fmt.Sprintf("f%03d", i), Body: []byte{1}}
		}
		entries[0].Name = SnapshotCfgName
		body, err := tailzip.EncodeCanonical(entries)
		if err != nil {
			t.Fatal(err)
		}
		src, err := sparse.NewSource(bytes.NewReader(body), uint64(len(body)), nil)
		if err != nil {
			t.Fatal(err)
		}
		s := &configReadStream{Source: src}
		if ok, err := ClaimsSnapshot(t.Context(), s); ok || err != nil {
			t.Errorf("%d ordinary entries: claim=%v err=%v", count, ok, err)
		}
	}
}
