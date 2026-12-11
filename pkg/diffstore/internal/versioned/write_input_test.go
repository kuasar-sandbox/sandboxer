package versioned

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
)

func TestWritePagesPreservesInput(t *testing.T) {
	for _, key := range []*[32]byte{nil, {1}} {
		t.Run(fmt.Sprintf("encrypted=%t", key != nil), func(t *testing.T) {
			s, _ := newTestStore(t, 64, key)
			// Force physical gaps on private overwrite. Reuse one input slice
			// across single-page runs, including the last occurrence of block 1.
			putPages(t, s, []uint64{0, 1, 2, 3, 4, 5, 6, 7}, 1)
			src := pageFor(3, 42)
			want := bytes.Clone(src)
			batch := []Page{{Block: 1, Data: pageFor(1, 2)}, {Block: 3, Data: src}, {Block: 1, Data: src}, {Block: 7, Data: src}}
			if err := s.WritePages(ctx, batch); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(src, want) {
				t.Fatal("caller page modified")
			}
			clear(src)
			buf := make([]byte, PageSize)
			for _, i := range []int64{1, 3, 7} {
				n, err := s.ReadAt(buf, i*PageSize)
				if n != PageSize || err != nil || !bytes.Equal(buf, want) {
					t.Fatalf("block %d: bytes=%d err=%v", i, n, err)
				}
			}
			failure := errors.New("injected data failure")
			s.beforeIO = func(stage string) error {
				if stage == "data" {
					return failure
				}
				return nil
			}
			copy(src, want)
			if err := s.WritePages(ctx, []Page{{Block: 3, Data: src}}); !errors.Is(err, failure) {
				t.Fatal(err)
			}
			if !bytes.Equal(src, want) {
				t.Fatal("caller page modified on failure")
			}
		})
	}
}
