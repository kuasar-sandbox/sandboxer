package artifact

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
)

func TestCheckpointStreamSparseTwoPass(t *testing.T) {
	ctx := context.Background()
	body := make([]byte, 5<<20)
	for i := range body {
		body[i] = byte(i/4096 + 1)
	}
	hole := sparse.Extent{Offset: 2<<20 + 4096, Size: 4096}
	src, err := sparse.NewSource(bytes.NewReader(body), uint64(len(body)), []sparse.Extent{hole})
	if err != nil {
		t.Fatal(err)
	}
	var want bytes.Buffer
	_, digest, err := tarstream.WriteTo(ctx, &want, "sandbox", src)
	if err != nil {
		t.Fatal(err)
	}
	counted := &failingLocationSource{inner: src, fail: ^uint64(0)}
	stream := &checkpointStream{Source: counted}
	defer stream.close()
	for pass := 1; pass <= 2; pass++ {
		var got bytes.Buffer
		_, actual, err := tarstream.WriteTo(ctx, &got, "sandbox", stream)
		if err != nil || digest != actual || !bytes.Equal(want.Bytes(), got.Bytes()) {
			t.Fatalf("pass %d: digest %s, error %v", pass, actual, err)
		}
		if n := counted.read.Load(); n != uint64(pass)*(src.Size()-hole.Size) {
			t.Fatalf("pass %d: read %d bytes", pass, n)
		}
	}
}

func TestCheckpointStreamPrefetchError(t *testing.T) {
	ctx := context.Background()
	const size = 256 << 10
	source := &failingLocationSource{inner: publishSource(t, bytes.Repeat([]byte{1}, 2*size)), fail: size}
	stream := &checkpointStream{Source: source}
	defer stream.close()
	run, err := stream.RunAt(0, source.Size())
	if err != nil || source.read.Load() != 0 {
		t.Fatalf("metadata walk: %v, read %d", err, source.read.Load())
	}
	buf := make([]byte, size)
	if _, err := run.ReadAt(ctx, buf, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := run.ReadAt(ctx, buf, size); !errors.Is(err, errInjectedLocationFailure) {
		t.Fatalf("prefetch error: %v", err)
	}
}

// Block the speculative read until the initiating caller cancels. A later
// demand read on the original run must use the new caller's context.
type cancelPrefetchSource struct{ sparse.Source }
type cancelPrefetchRun struct{ sparse.Run }

func (s cancelPrefetchSource) RunAt(off, limit uint64) (sparse.Run, error) {
	r, err := s.Source.RunAt(off, limit)
	if err != nil || off == 0 {
		return r, err
	}
	return cancelPrefetchRun{r}, nil
}

func (r cancelPrefetchRun) ReadAt(ctx context.Context, dst []byte, off uint64) (int, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}

func TestCheckpointStreamCanceledPrefetch(t *testing.T) {
	const size = 128 << 10
	data := make([]byte, 2*size)
	data[size] = 42
	stream := &checkpointStream{Source: cancelPrefetchSource{publishSource(t, data)}}
	defer stream.close()
	run, err := stream.RunAt(0, stream.Size())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	buf := make([]byte, size)
	if _, err := run.ReadAt(ctx, buf, 0); err != nil {
		t.Fatal(err)
	}
	cancel()
	n, err := run.ReadAt(context.Background(), buf, size)
	if err != nil || n != size || !bytes.Equal(buf, data[size:]) {
		t.Fatalf("read after canceled prefetch: n=%d err=%v first byte=%d", n, err, buf[0])
	}
}
