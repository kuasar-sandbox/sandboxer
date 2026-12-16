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
