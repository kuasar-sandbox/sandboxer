package carrier

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tailzip"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
)

type layoutProbe struct {
	sparse.Source
	cancel context.CancelFunc
	calls  int
}

func (p *layoutProbe) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	p.calls++
	if p.cancel != nil {
		p.cancel()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return p.Source.RunAt(off, limit)
}

func TestRunAtContextThroughCarrierAndZIP(t *testing.T) {
	payload, err := sparse.NewSource(bytes.NewReader([]byte("abcdef")), 6, nil)
	if err != nil {
		t.Fatal(err)
	}
	tail, err := tailzip.Encode([]tailzip.Entry{{Name: "meta", Body: []byte("metadata")}})
	if err != nil {
		t.Fatal(err)
	}
	for _, native := range []bool{false, true} {
		probe := &layoutProbe{Source: payload}
		var src sparse.Source = probe
		if native {
			src = WithInfo(src, Info{Format: "test"})
		}
		zip, err := AppendZIP(src, tail)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := zip.(TarStreamProvider); ok != native {
			t.Fatal("changed ZIP producer capability")
		}
		if _, ok := zip.(tarstream.IdentityProvider); !ok {
			t.Fatal("lost ZIP identity")
		}
		section := BindSection(tailzip.Section{Source: WithOwner(zip, nil), Base: 1, Length: 7})
		ctx, cancel := context.WithCancel(t.Context())
		probe.cancel = cancel
		_, err = RunAtContext(ctx, section, 1, 100)
		cancel()
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("pending lookup lost cancellation: %v", err)
		}
		// An independent lookup still reaches exactly the selected payload.
		probe.cancel = nil
		run, err := RunAtContext(t.Context(), section, 1, 100)
		if err != nil || run.Offset() != 1 || run.End() != 5 {
			t.Fatalf("payload bounds: %v %v", run, err)
		}
		var buf [4]byte
		if _, err = run.ReadAt(t.Context(), buf[:], 0); err != nil || string(buf[:]) != "cdef" {
			t.Fatalf("shifted payload: %q %v", buf, err)
		}
		run, err = RunAtContext(t.Context(), section, 5, 100)
		if err != nil || run.Offset() != 5 || run.End() != 7 || probe.calls != 2 {
			t.Fatalf("tail crossed the payload boundary: %v %v calls=%d", run, err, probe.calls)
		}
	}
}

func TestPreparedLayoutLifetime(t *testing.T) {
	raw, err := sparse.NewSource(bytes.NewReader(bytes.Repeat([]byte{1}, 8192)), 8192, nil)
	if err != nil {
		t.Fatal(err)
	}
	probe := &layoutProbe{Source: raw}
	owner := WithOwner(probe, nil)
	measure, stop := context.WithCancel(t.Context())
	p, err := Prepare(measure, "overlay", owner)
	stop()
	if err != nil || probe.calls == 0 {
		t.Fatalf("measurement: %v, calls=%d", err, probe.calls)
	}
	if _, err := p.Plan(t.Context()); err != nil {
		t.Fatalf("cached context leaked: %v", err)
	}
	first := probe.calls
	ctx, cancel := context.WithCancel(t.Context())
	write, err := PrepareForWrite(ctx, "overlay", owner)
	if err != nil || first != probe.calls {
		cancel()
		t.Fatalf("identity remeasured: %v, calls=%d", err, probe.calls)
	}
	probe.cancel = cancel
	_, err = write.Plan(ctx)
	cancel()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("write did not cancel: %v", err)
	}
	probe.cancel = nil
	fresh, err := Prepare(t.Context(), "overlay", owner)
	if err != nil || fresh != p {
		t.Fatalf("cached identity changed: %v", err)
	}
	if _, err := fresh.Plan(t.Context()); err != nil {
		t.Fatalf("write cancellation leaked: %v", err)
	}
}
