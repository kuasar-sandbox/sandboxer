package restore

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
)

func TestOpenLayeredDiskBaseLowerCapacity(t *testing.T) {
	const topSize = 3 * 4096
	for _, tc := range []struct {
		name  string
		lower int
	}{
		{"short unaligned lower", 4096 + 137},
		{"equal lower", topSize},
		{"oversized lower", topSize + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topBytes := bytes.Repeat([]byte{0x54}, topSize)
			clear(topBytes[256:512]) // Written zero data must still mask the lower.
			clear(topBytes[1024:8192])
			topSource, err := sparse.NewSource(bytes.NewReader(topBytes), topSize,
				[]sparse.Extent{{Offset: 1024, Size: 8192 - 1024}})
			if err != nil {
				t.Fatal(err)
			}
			lowerBytes := bytes.Repeat([]byte{0x4c}, tc.lower)
			lowerSource, err := sparse.NewSource(bytes.NewReader(lowerBytes), uint64(tc.lower), nil)
			if err != nil {
				t.Fatal(err)
			}
			top := &restoreCloseTrackingStream{Source: topSource}
			lower := &restoreCloseTrackingStream{Source: lowerSource}
			streams := map[string]fetch.Stream{"top": top, "lower": lower}
			reader, err := openLayeredDiskBase(context.Background(), []string{"top", "lower"},
				func(_ context.Context, ref string) (fetch.Stream, error) { return streams[ref], nil })
			if tc.lower > topSize {
				if err == nil || !strings.Contains(err.Error(), "top size") {
					if reader != nil {
						_ = reader.Close()
					}
					t.Fatalf("oversized lower: reader=%v error=%v", reader, err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if reader.Size() != topSize {
					t.Fatalf("size=%d, want %d", reader.Size(), topSize)
				}
				want := bytes.Clone(topBytes)
				copy(want[1024:8192], lowerBytes[1024:min(tc.lower, 8192)])
				got := make([]byte, topSize)
				n, readErr := reader.ReadAt(got, 0)
				closeErr := reader.Close()
				if readErr != nil || n != len(got) || !bytes.Equal(got, want) {
					t.Fatalf("layered read: n=%d error=%v content matches=%t", n, readErr, bytes.Equal(got, want))
				}
				if closeErr != nil {
					t.Fatal(closeErr)
				}
			}
			if top.closes != 1 || lower.closes != 1 {
				t.Fatalf("close counts: top=%d lower=%d, want 1/1", top.closes, lower.closes)
			}
		})
	}
}

func TestPreflightRestoreDiskGraphLowerCapacity(t *testing.T) {
	const topSize = 8192
	for _, where := range []string{"root", "data disk"} {
		for _, tc := range []struct {
			name  string
			lower int
		}{
			{"short unaligned lower", 4096 + 137},
			{"equal lower", topSize},
			{"oversized lower", topSize + 1},
		} {
			t.Run(where+"/"+tc.name, func(t *testing.T) {
				dir := t.TempDir()
				ext4 := make([]byte, topSize)
				ext4[1024+0x38], ext4[1024+0x38+1] = 0x53, 0xef
				topSource, err := sparse.NewSource(bytes.NewReader(ext4), topSize,
					[]sparse.Extent{{Offset: 4096, Size: topSize - 4096}})
				if err != nil {
					t.Fatal(err)
				}
				topRef, _, err := snapshot.NewFileSink(dir, "top", nil, false, nil).
					AbsorbOverlaySource(context.Background(), topSource)
				if err != nil {
					t.Fatal(err)
				}
				lowerRef, _, err := snapshot.NewFileSink(dir, "lower", nil, false, nil).
					AbsorbOverlaySource(context.Background(),
						sparse.Dense(bytes.NewReader(make([]byte, tc.lower)), uint64(tc.lower)))
				if err != nil {
					t.Fatal(err)
				}
				cfg := &config.SandboxConfig{Boot: config.BootConfig{Root: config.RootConfig{Base: topRef}}}
				target := &cfg.Boot.Root
				if where == "data disk" {
					cfg.Boot.Disks = []config.DiskConfig{{Name: "data", RootConfig: config.RootConfig{Base: topRef}}}
					target = &cfg.Boot.Disks[0].RootConfig
				}
				target.BaseFromRefs = []string{lowerRef}
				err = preflightRestoreDiskGraph(context.Background(), cfg, Options{
					SandboxID: "short-lower",
					BaseRoot:  filepath.Join(dir, "active"),
				}, dir, [32]byte{})
				if tc.lower > topSize {
					if err == nil || !strings.Contains(err.Error(), "top size") {
						t.Fatalf("oversized lower accepted: %v", err)
					}
				} else if err != nil {
					t.Fatalf("valid lower capacity rejected: %v", err)
				}
			})
		}
	}
}

type pendingDiskLayer struct {
	*restoreCloseTrackingStream
	release chan struct{}
}

func (p *pendingDiskLayer) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	r, err := p.RunAtContext(ctx, off, uint64(len(b)))
	if err != nil {
		return 0, err
	}
	return r.ReadAt(ctx, b, 0)
}

func (p *pendingDiskLayer) RunAt(off, limit uint64) (sparse.Run, error) {
	return p.RunAtContext(context.Background(), off, limit)
}
func (p *pendingDiskLayer) RunAtContext(ctx context.Context, off, limit uint64) (sparse.Run, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.release:
		return p.Source.RunAt(off, limit)
	}
}

func TestRaceLayeredDiskReadCancellation(t *testing.T) {
	for _, refs := range [][]string{{"cold"}, {"hole", "cold"}, {"cold", "hole"}} {
		t.Run(strings.Join(refs, "-"), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				want := bytes.Repeat([]byte{42}, 4096)
				raw, err := sparse.NewSource(bytes.NewReader(want), 4096, nil)
				if err != nil {
					t.Fatal(err)
				}
				hole, err := sparse.NewSource(bytes.NewReader(nil), 4096, []sparse.Extent{{Size: 4096}})
				if err != nil {
					t.Fatal(err)
				}
				cold := &pendingDiskLayer{&restoreCloseTrackingStream{Source: raw}, make(chan struct{})}
				empty := &restoreCloseTrackingStream{Source: hole}
				base, err := openLayeredDiskBase(t.Context(), refs, func(_ context.Context, ref string) (fetch.Stream, error) {
					if ref == "cold" {
						return cold, nil
					}
					return empty, nil
				})
				if err != nil {
					t.Fatal(err)
				}
				reader := base.(*diffstore.StreamReader)
				dst := make([]byte, len(want))
				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)
				go func() { _, err := reader.ReadAtContext(ctx, dst, 0); done <- err }()
				synctest.Wait()
				cancel()
				synctest.Wait()
				select {
				case err := <-done:
					if !errors.Is(err, context.Canceled) {
						t.Errorf("read cancellation: %v", err)
					}
				default:
					t.Error("read still waiting for cold layout")
					close(cold.release)
					<-done
					reader.Close()
					return
				}
				close(cold.release)
				if n, err := reader.ReadAtContext(t.Context(), dst, 0); n != len(dst) || err != nil || !bytes.Equal(want, dst) {
					t.Errorf("fresh read: %d, %v", n, err)
				}
				if err := reader.Close(); err != nil || cold.closes != 1 || empty.closes != len(refs)-1 {
					t.Fatalf("close: %d/%d %v", cold.closes, empty.closes, err)
				}
			})
		})
	}
}
