//go:build linux

package gvisorstate

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/encoding/protowire"
)

func testInfo() Info {
	return Info{Build: "test", ControlID: strings.Repeat("1", 32), CPUs: 1, Capacity: 512 << 20, Budget: 128 << 20}
}

func metadata(records []record) []byte {
	add := binary.LittleEndian.AppendUint64
	ext := add(add([]byte("K2MAP001"), uint64(len(records))), page)
	// Version 1 with one 1 GiB chunk.
	pb := []byte{8, 1, 18, 0}
	for _, r := range records {
		for _, v := range []uint64{r.stream, r.length, r.offset, r.source} {
			ext = add(ext, v)
		}
		acct := protowire.AppendVarint([]byte{8}, r.offset)
		acct = protowire.AppendVarint(append(acct, 16), r.offset+r.length)
		acct = append(acct, 40, 1)
		pb = protowire.AppendBytes(append(pb, 26), acct)
	}
	ext = append(ext, bytes.Repeat([]byte{'V'}, int(page))...)
	pb = protowire.AppendBytes(protowire.AppendTag(pb, 50001, protowire.BytesType), ext)
	return append(add(nil, uint64(len(pb))), pb...)
}

func synthetic(t *testing.T, spans []record, parent *Images) *Capture {
	t.Helper()
	meta := metadata(spans)
	l, err := decodeLayout(meta, chunk)
	if err != nil {
		t.Fatal(err)
	}
	c := &Capture{File: os.Stdin, layout: l, size: chunk, state: state{Checkpoint: []byte("opaque"), Meta: meta}, phase: "prepared"}
	if err := c.Encode(testInfo(), parent); err != nil {
		t.Fatal(err)
	}
	return c
}

type counted struct {
	calls int
	fail  bool
}

func (c *counted) ReadAt(p []byte, off int64) (int, error) {
	c.calls++
	if c.fail {
		return 0, unix.EIO
	}
	for i := range p {
		p[i] = byte('A' + (off+int64(i))/4096)
	}
	return len(p), nil
}

func TestLayeredMemoryFile(t *testing.T) {
	prior := synthetic(t, []record{{0, page, 0, special}, {page, page, page, local}, {2 * page, page, 2 * page, local}, {3 * page, page, 3 * page, local}}, nil)
	src := new(counted)
	parent, err := Open(prior.ConfigJSON, prior.StateJSON, "test", src)
	if err != nil {
		t.Fatal(err)
	}
	next := synthetic(t, []record{{0, page, 0, special}, {page, 2 * page, page, page}, {3 * page, page, 4 * page, local}}, parent)
	if got := next.View; got.Materialized[0] != 16 || got.Dirty[0] != 16 || got.Released[0] != 9 {
		t.Fatal("wrong M/D/R for new, inherited, released or VVAR pages")
	}
	img, err := Open(next.ConfigJSON, next.StateJSON, "test", src)
	if err != nil {
		t.Fatal(err)
	}
	source, err := sparse.NewSource(src, chunk, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := img.CheckCoverage(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	if src.calls != 0 {
		t.Fatal("preflight read page contents")
	}
	buf := make([]byte, 2+2*page)
	if _, err := img.Pages.ReadAt(buf, int64(page)-1); err != nil {
		t.Fatal(err)
	}
	if buf[0] != 'V' || buf[1] != 'B' || buf[page+1] != 'C' || buf[2*page+1] != 'E' {
		t.Fatal("incorrect scatter read")
	}
	if n, err := img.Pages.ReadAt(buf, img.Pages.Size()-1); n != 1 || err != io.EOF {
		t.Fatal(n, err)
	}
	src.fail = true
	if _, err := img.Pages.ReadAt(buf, int64(page)); !errors.Is(err, unix.EIO) {
		t.Fatal(err)
	}
	if _, err := img.Pages.ReadAt(buf, -1); err == nil {
		t.Fatal("negative offset accepted")
	}
	if _, err := next.layout.view(chunk, nil); err == nil {
		t.Fatal("missing parent accepted")
	}
	next.layout.spans[1].source = 0
	if _, err := next.layout.view(chunk, parent); err == nil {
		t.Fatal("inheritance through VVAR accepted")
	}
}

func TestRejectMalformedImage(t *testing.T) {
	valid := []record{{0, page, 0, special}, {page, page, 2 * page, local}}
	c := synthetic(t, valid, nil)
	for _, bad := range [][]record{
		valid[1:], {{0, page, 0, special}, {page, page, page, special}},
		{valid[0], {page, page, 0, local}}, {valid[0], {page, page, chunk, local}},
		{valid[0], {page, page, page, math.MaxUint64 - 2}},
		{valid[0], {page, 0, 2 * page, local}}, {valid[0], {2 * page, page, 2 * page, local}},
		{valid[0], {page, math.MaxUint64 - 4095, page, local}},
	} {
		if _, err := decodeLayout(metadata(bad), chunk); err == nil {
			t.Fatalf("bad layout accepted %v", bad)
		}
	}
	b := metadata(valid)
	i := bytes.Index(b, []byte("K2MAP001"))
	binary.LittleEndian.PutUint64(b[i+24+32+16:], 3*page)
	if _, err := decodeLayout(b, chunk); err == nil {
		t.Fatal("accepted forged committed range")
	}
	for _, n := range []int{0, 7, 8, len(b) - 1} {
		if _, err := decodeLayout(b[:n], chunk); err == nil {
			t.Fatal("accepted truncated metadata")
		}
	}
	if _, err := Open(c.ConfigJSON, c.StateJSON, "other", new(counted)); err == nil {
		t.Fatal("accepted wrong build")
	}
	if _, err := Open(c.ConfigJSON, c.StateJSON, "test", bytes.NewReader(nil)); err == nil {
		t.Fatal("accepted wrong domain")
	}
	dup := bytes.Replace(c.ConfigJSON, []byte("{"), []byte(`{"cpus":1,`), 1)
	if _, _, err := Inspect(dup, "test"); err == nil {
		t.Fatal("accepted duplicate key")
	}
	bad := testInfo()
	bad.Budget = bad.Capacity + page
	if err := c.Encode(bad, nil); err == nil {
		t.Fatal("accepted oversized budget")
	}
}

func TestFileTransition(t *testing.T) {
	raw, err := unix.MemfdCreate("test-capture", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		t.Fatal(err)
	}
	c := &Capture{live: os.NewFile(uintptr(raw), "memory"), size: chunk, phase: "prepared"}
	defer c.Close()
	if err := c.live.Truncate(chunk); err != nil {
		t.Fatal(err)
	}
	if err := c.Seal(); err == nil {
		t.Fatal("early final seal")
	}
	if err := c.SealGeometry(); err != nil {
		t.Fatal(err)
	}
	if err := c.live.Truncate(0); err == nil {
		t.Fatal("not size sealed")
	}
	c.phase = "retiring"
	if err := c.Seal(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.live.WriteAt([]byte("x"), 0); err == nil {
		t.Fatal("not write sealed")
	}
	if err := c.Abort(t.Context()); err == nil {
		t.Fatal("resumed after retirement")
	}
}

func TestRetiredMemoryFileWaitsForLastWriter(t *testing.T) {
	fd, err := unix.MemfdCreate("test-writer", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		t.Fatal(err)
	}
	c := &Capture{live: os.NewFile(uintptr(fd), "memory"), size: 4096, phase: "retiring"}
	defer c.Close()
	if err := c.live.Truncate(4096); err != nil {
		t.Fatal(err)
	}
	mapped, err := unix.Mmap(fd, 0, 4096, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		t.Fatal(err)
	}
	expired, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.sealRetired(expired); !errors.Is(err, unix.EBUSY) || !errors.Is(err, context.Canceled) {
		unix.Munmap(mapped)
		t.Fatalf("live writer must prevent sealing: %v", err)
	}
	released := make(chan error, 1)
	time.AfterFunc(30*time.Millisecond, func() { released <- unix.Munmap(mapped) })
	err = c.Seal()
	if unmap := <-released; unmap != nil || err != nil {
		t.Fatalf("unmap=%v seal=%v", unmap, err)
	}
	if _, err := c.live.WriteAt([]byte("x"), 0); !errors.Is(err, unix.EPERM) {
		t.Fatalf("post-seal write: %v", err)
	}
}

func TestReconcileLostDecision(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s")
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	stat, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	c := &Capture{control: endpoint{path, stat}, epoch: 7, phase: "prepared"}
	done := make(chan error, 1)
	go func() {
		for _, a := range []string{"retire", "query"} {
			peer, err := l.Accept()
			if err != nil {
				done <- err
				return
			}
			var req struct {
				Arg struct {
					Epoch  uint64
					Action string
				}
			}
			err = json.NewDecoder(peer).Decode(&req)
			if err == nil && (req.Arg.Action != a || req.Arg.Epoch != 7) {
				err = errors.New("decision identity mismatch")
			}
			if err == nil && a == "query" {
				_, err = io.WriteString(peer, `{"success":true,"result":"retiring"}`)
			}
			peer.Close()
			if err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := c.Retire(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Retire(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
