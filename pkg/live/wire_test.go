package live

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

const vectorRef = "live://eyJzYW5kYm94SUQiOiJzMSIsImNoZWNrcG9pbnRJRCI6ImMxIiwiYXJ0aWZhY3RJRCI6IkUvZzEvdjEifQ"

type fragmentReader struct{ io.Reader }

func (r fragmentReader) Read(b []byte) (int, error) { return r.Reader.Read(b[:min(len(b), 1)]) }

func TestFramesFragmentationAndBounds(t *testing.T) {
	var wire bytes.Buffer
	want := []Frame{{Op: DataOp, ID: 9, Payload: []byte("arbitrary data")}, {Op: ReleasedOp}}
	for _, f := range want {
		if err := WriteFrame(&wire, f); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range want {
		got, err := ReadFrame(fragmentReader{&wire})
		if err != nil || got.Op != f.Op || got.ID != f.ID || !bytes.Equal(got.Payload, f.Payload) {
			t.Fatalf("got %+v %v, want %+v", got, err, f)
		}
	}
	if _, err := ReadFrame(&wire); err != io.EOF {
		t.Fatal(err)
	}
	for _, n := range []uint32{0, 8, MaxFrame + 1, ^uint32(0)} {
		var h [4]byte
		binary.BigEndian.PutUint32(h[:], n)
		if _, err := ReadFrame(bytes.NewReader(h[:])); !errors.Is(err, ErrProtocol) {
			t.Fatalf("length %d: %v", n, err)
		}
	}
	if err := WriteFrame(&wire, Frame{Op: DataOp, Payload: make([]byte, MaxFrame-8)}); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestStrictRegistrationAndMetadata(t *testing.T) {
	for _, raw := range []string{
		`{}`, `null`, `[]`, `{"ref":null}`, `{"ref":"` + vectorRef + `","ref":"` + vectorRef + `"}`,
		`{"ref":"` + vectorRef + `","priority":2}`, `{"ref":"` + vectorRef + `","priority":1.0}`,
		`{"ref":"` + vectorRef + `","haveLayout":null}`, `{"ref":"` + vectorRef + `","extra":false}`,
		`{"ref":"` + vectorRef + `"}{}`, `{"ref":"` + vectorRef + `@source:A"}`,
		`{"Ref":"` + vectorRef + `"}`, `{"ref":"` + vectorRef + `","priority":{}}`,
	} {
		if _, err := parseRegistration(Frame{Op: RegisterOp, Payload: []byte(raw)}); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
	r, err := parseRegistration(Frame{Op: RegisterOp, Payload: []byte(`{"ref":"` + vectorRef + `","haveLayout":true,"priority":1}`)})
	if err != nil || !r.HaveLayout || r.Priority != 1 {
		t.Fatalf("%+v %v", r, err)
	}
	for _, raw := range []string{
		`{"ref":"` + vectorRef + `","role":"E","entry":"x","size":0}`,
		`{"ref":"` + vectorRef + `","role":"E","entry":"x","size":0,"payloadSize":1}`,
		`{"ref":"` + vectorRef + `","role":"E","entry":"x","size":-1,"payloadSize":0}`,
		`{"ref":"` + vectorRef + `","role":"E","entry":"x","size":1e3,"payloadSize":0}`,
	} {
		if _, err := parseMetadata(Frame{Op: MetaOp, Payload: []byte(raw)}); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
}

func TestRunsMustCoverExactlyWithoutOverflow(t *testing.T) {
	b := make([]byte, 28)
	binary.BigEndian.PutUint16(b[8:10], 2)
	b[10], b[19] = byte(sparse.Hole), byte(sparse.Data)
	binary.BigEndian.PutUint64(b[11:19], 17)
	binary.BigEndian.PutUint64(b[20:28], 19)
	f := Frame{Op: RunsOp, Payload: b}
	runs, end, err := parseRuns(f, 0, 36)
	if err != nil || end != 36 || len(runs) != 2 || runs[1].start != 17 {
		t.Fatalf("%+v %d %v", runs, end, err)
	}
	if _, _, err = parseRuns(f, end, 36); err == nil {
		t.Fatal("accepted a second layout after coverage")
	}
	for _, change := range []func([]byte){
		func(b []byte) { b[7] = 1 }, func(b []byte) { b[10] = 3 },
		func(b []byte) { binary.BigEndian.PutUint64(b[11:19], 0) },
		func(b []byte) { binary.BigEndian.PutUint64(b[20:28], ^uint64(0)) },
		func(b []byte) { binary.BigEndian.PutUint16(b[8:10], 1025) },
	} {
		bad := bytes.Clone(b)
		change(bad)
		if _, _, err := parseRuns(Frame{Op: RunsOp, Payload: bad}, 0, 36); err == nil {
			t.Fatal("accepted invalid layout")
		}
	}
}
