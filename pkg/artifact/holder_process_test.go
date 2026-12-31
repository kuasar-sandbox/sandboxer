package artifact

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
)

// Exercise the launcher with the actual CLI, inherited configuration and
// process boundary. No receiving goroutine is injected into the resolver.
func TestMain(m *testing.M) {
	if inherited := os.Getenv("KUASAR_TEST_HOLDER_BINARY"); inherited != "" {
		os.Setenv("PATH", filepath.Dir(inherited)+string(os.PathListSeparator)+os.Getenv("PATH"))
		os.Exit(m.Run())
	}
	dir, err := os.MkdirTemp("", "artifact-holder-test-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	binary := filepath.Join(dir, "sandbox-ctl")
	command := exec.Command("../../scripts/with-cli-workspace.sh", filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-o", binary, "./cmd/sandbox-ctl")
	command.Stdout = os.Stdout
	command.Stderr = os.Stderr
	if err = command.Run(); err != nil {
		os.RemoveAll(dir)
		os.Exit(1)
	}
	os.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	result := m.Run()
	os.RemoveAll(dir)
	os.Exit(result)
}

// A regular file at the owned workspace models a retryable filesystem failure.
// It blocks only the save writer; metadata and foreground READ remain live.
func blockLiveHolderWrites(t *testing.T, o *LiveOwner, refs ...string) func() {
	t.Helper()
	var files []string
	for _, raw := range refs {
		ref, err := manifest.ParseRef(raw)
		if err != nil {
			t.Fatal(err)
		}
		o.mu.Lock()
		id, ok := o.record.Aliases[ref.Source]
		o.mu.Unlock()
		if !ok {
			t.Fatal("missing binding", ref.Source)
		}
		sum := sha256.Sum256([]byte(liveObjectKey(id, ref)))
		path := filepath.Join(o.directory, fmt.Sprintf("%x.data", sum))
		if err = os.WriteFile(path, []byte("save temporarily unavailable"), 0600); err != nil {
			t.Fatal(err)
		}
		files = append(files, path)
	}
	unblock := sync.OnceFunc(func() {
		for _, p := range files {
			if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
				t.Error(err)
			}
		}
	})
	t.Cleanup(unblock)
	return unblock
}

func cleanupLiveHolder(t *testing.T, o *LiveOwner) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := holder.NewStore(filepath.Dir(o.directory))
	if err != nil {
		t.Error(err)
		return
	}
	records, err := store.Records()
	if err != nil {
		t.Error(err)
		return
	}
	for _, r := range records {
		if !r.Complete && !r.Deleted {
			for {
				err = store.MarkDeleting(r.ID, false)
				if !errors.Is(err, holder.ErrInUse) {
					break
				}
				select {
				case <-ctx.Done():
					err = ctx.Err()
				case <-time.After(time.Millisecond):
					continue
				}
				break
			}
			if err == nil {
				err = store.ExecuteDeletion(ctx, r.ID)
			}
			if err != nil {
				t.Error("holder cleanup:", err)
			}
		}
	}
	if err = o.Wait(ctx); err != nil {
		t.Log("holder stopped:", err)
	}
}
