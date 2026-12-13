package checkpoint

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

type completionStream struct{ sparse.Source }

func (*completionStream) Close() error { return nil }
func completionSource() (fetch.Stream, error) {
	s, err := sparse.NewSource(bytes.NewReader(make([]byte, 4096)), 4096, nil)
	return &completionStream{s}, err
}

func TestCompletionExitHelper(t *testing.T) {
	dir := os.Getenv("CHECKPOINT_COMPLETION_DIR")
	if dir == "" {
		return
	}
	store, err := holder.NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	record, err := store.Read(os.Getenv("CHECKPOINT_COMPLETION_ID"))
	if err != nil {
		t.Fatal(err)
	}
	// A launched Holder acquires a fresh writer identity for the same content.
	record.Owner, err = resource.NewClientID()
	if err != nil {
		t.Fatal(err)
	}
	gate := make(chan struct{})
	task := holder.Task{Record: record, Cleanup: store.CleanupOwned, Local: func(context.Context, holder.Record) (fetch.Stream, error) { return completionSource() },
		Prepare: func(context.Context) (fetch.Stream, holder.Metadata, error) {
			s, err := completionSource()
			return s, *record.Metadata, err
		},
		Save: func(ctx context.Context, _ sparse.Source, _ holder.Record) (holder.Completion, fetch.Stream, error) {
			select {
			case <-gate:
			case <-ctx.Done():
				return holder.Completion{}, nil, ctx.Err()
			}
			s, err := completionSource()
			return holder.Completion{Ref: "local-proof"}, s, err
		}}
	runtime, err := holder.NewRuntime(store, record.Owner, []holder.Task{task}, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = runtime.PrepareListener(); err != nil {
		t.Fatal(err)
	}
	if err = runtime.PublishProvider(); err != nil {
		t.Fatal(err)
	}
	go func() { bufio.NewScanner(os.Stdin).Scan(); close(gate) }()
	fmt.Println("ready")
	if err = runtime.Run(); err != nil {
		t.Fatal(err)
	}
}

func TestStateRechecksCompletionAfterProviderExit(t *testing.T) {
	for _, kind := range []string{"disk", "memory"} {
		for _, completed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/complete=%t", kind, completed), func(t *testing.T) {
				dir := t.TempDir()
				store, err := holder.NewStore(dir)
				if err != nil {
					t.Fatal(err)
				}
				owner, _ := resource.NewClientID()
				g := Manifest{ID: owner, CheckpointID: "C1", Disks: []Disk{{ID: DiskID(owner, "root"), Name: "root", Role: "overlay", Generation: 1, Info: diffstore.Info{DiffID: "root", BaseID: "base", LogicalSize: 4096}}}}
				record := g.diskRecord(g.Disks[0])
				if err = store.Create(record); err != nil {
					t.Fatal(err)
				}
				if kind == "memory" {
					if err = store.Commit(record.ID, owner, holder.Completion{Ref: "disk-complete"}); err != nil {
						t.Fatal(err)
					}
					record = holder.Record{Version: holder.Version, ID: "memory", Owner: owner, Origin: holder.Origin{Kind: "memfd", Ref: "memory-source"}, Metadata: record.Metadata}
					g.Memory = &record
					if err = store.Create(record); err != nil {
						t.Fatal(err)
					}
				}
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCompletionExitHelper$")
				cmd.Env = append(os.Environ(), "CHECKPOINT_COMPLETION_DIR="+dir, "CHECKPOINT_COMPLETION_ID="+record.ID)
				in, _ := cmd.StdinPipe()
				out, _ := cmd.StdoutPipe()
				var stderr bytes.Buffer
				cmd.Stderr = &stderr
				if err = cmd.Start(); err != nil {
					t.Fatal(err)
				}
				defer cmd.Process.Kill()
				defer in.Close()
				scan := bufio.NewScanner(out)
				var childOutput string
				ready := false
				for scan.Scan() {
					if scan.Text() == "ready" {
						ready = true
						break
					}
					childOutput += scan.Text() + "\n"
				}
				if !ready {
					cmd.Wait()
					t.Fatalf("child not ready: %s %s", childOutput, stderr.String())
				}
				first := true
				state, err := g.state(func(id string) (holder.Record, error) {
					r, err := store.Read(id)
					if id == record.ID && first {
						first = false
						if completed {
							fmt.Fprintln(in, "save")
							if e := cmd.Wait(); e != nil {
								t.Fatalf("child save: %v %s", e, stderr.String())
							}
						} else {
							cmd.Process.Kill()
							cmd.Wait()
						}
					}
					return r, err
				})
				if err != nil {
					t.Fatal(err)
				}
				if state.Readable != completed || state.AllLocal != completed || state.DisksLocal != (completed || kind == "memory") {
					b, _ := json.Marshal(state)
					t.Fatalf("stale provider snapshot: %s", b)
				}
			})
		}
	}
}
