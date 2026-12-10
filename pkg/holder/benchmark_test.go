package holder

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
	"golang.org/x/sys/unix"
)

type holderPerformanceResult struct {
	Pattern, Path                     string
	Workers, Block, Operations        int
	P50US, P95US, P99US, MiBPerSecond float64
	Faults                            map[string]uint64 `json:",omitempty"`
}

// Opt-in measurement uses a real child process and the exact same inherited
// memfd for the old direct-FD path and unified READ. It does not model Guest
// execution; the maintained VM checkpoint case measures Pause/Resume separately.
func TestHolderReadPerformance(t *testing.T) {
	if os.Getenv("KUASAR_HOLDER_PERFORMANCE") != "1" {
		t.Skip("explicit performance run")
	}
	const size = 64 << 20
	fd, err := unix.MemfdCreate("holder-perf", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		t.Fatal(err)
	}
	file := os.NewFile(uintptr(fd), "perf")
	defer file.Close()
	page := make([]byte, 4096)
	for off := 0; off < size; off += len(page) {
		for i := range page {
			page[i] = byte((off / 4096) % 251)
		}
		if _, err = file.Write(page); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = unix.FcntlInt(file.Fd(), unix.F_ADD_SEALS, unix.F_SEAL_GROW|unix.F_SEAL_SHRINK|unix.F_SEAL_WRITE); err != nil {
		t.Fatal(err)
	}
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	owner, _ := resource.NewClientID()
	m := Metadata{Role: "memory", Entry: "memory", Size: size, PayloadSize: size}
	if err = store.Create(Record{Version: Version, ID: "perf", Owner: owner, Origin: Origin{Kind: "memfd", Ref: "perf"}, Metadata: &m}); err != nil {
		t.Fatal(err)
	}
	child := exec.Command(os.Args[0], "-test.run=^TestHolderPerformanceChild$", "-test.timeout=2m")
	child.Env = append(os.Environ(), "HOLDER_PERF_DIRECTORY="+store.Directory)
	child.ExtraFiles = []*os.File{file}
	child.Stderr = os.Stderr
	out, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	in, err := child.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if err = child.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { in.Close(); child.Process.Kill(); child.Wait() })
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil || line != "ready\n" {
		t.Fatalf("child ready %q %v", line, err)
	}
	startup := time.Since(started)
	started = time.Now()
	source, err := Open(context.Background(), store, "perf", func(context.Context, Record) (fetch.Stream, error) { return nil, ErrUnavailable })
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	openTime := time.Since(started)
	results := []holderPerformanceResult{}
	for _, cfg := range []struct {
		name                       string
		workers, block, operations int
		random                     bool
	}{{"random-4k", 1, 4096, 10000, true}, {"concurrent-4k", 16, 4096, 2000, true}, {"sequential", 1, MaxRead, 2048, false}} {
		for _, path := range []string{"direct-fd", "holder-rpc"} {
			read := func(b []byte, off uint64) (int, error) {
				if path == "direct-fd" {
					return file.ReadAt(b, int64(off))
				}
				return source.ReadAt(context.Background(), b, off)
			}
			warm := make([]byte, cfg.block)
			for n := 0; n < 128; n++ {
				if _, err = read(warm, 0); err != nil {
					t.Fatal(err)
				}
			}
			all := make([][]float64, cfg.workers)
			errs := make(chan error, cfg.workers)
			var wg sync.WaitGroup
			start := time.Now()
			for worker := 0; worker < cfg.workers; worker++ {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					b := make([]byte, cfg.block)
					samples := make([]float64, 0, cfg.operations)
					seed := uint64(42 + w)
					for n := 0; n < cfg.operations; n++ {
						off := (uint64(n) * uint64(cfg.block)) % size
						if cfg.random {
							seed = seed*6364136223846793005 + 1
							off = (seed % (size / 4096)) * 4096
						}
						before := time.Now()
						count, err := read(b, off)
						elapsed := time.Since(before)
						if err != nil || count != len(b) || b[0] != byte((off/4096)%251) {
							errs <- fmt.Errorf("read %d at %d: %v", count, off, err)
							return
						}
						samples = append(samples, float64(elapsed.Nanoseconds())/1000)
					}
					all[w] = samples
				}(worker)
			}
			wg.Wait()
			seconds := time.Since(start).Seconds()
			close(errs)
			for err := range errs {
				t.Fatal(err)
			}
			samples := []float64{}
			for _, v := range all {
				samples = append(samples, v...)
			}
			sort.Float64s(samples)
			results = append(results, holderPerformanceResult{cfg.name, path, cfg.workers, cfg.block, len(samples), samples[len(samples)*50/100], samples[len(samples)*95/100], samples[len(samples)*99/100], float64(len(samples)*cfg.block) / (1 << 20) / seconds, nil})
		}
	}
	raw, err := sparse.NewSource(io.NewSectionReader(file, 0, size), size, nil)
	if err != nil {
		t.Fatal(err)
	}
	results = append(results, measureHolderFaults(t, &testStream{Source: raw}, "direct-fd"))
	results = append(results, measureHolderFaults(t, source, "holder-rpc"))
	report := struct {
		SourceBytes       int
		StartupUS, OpenUS float64
		Results           []holderPerformanceResult
	}{size, float64(startup.Nanoseconds()) / 1000, float64(openTime.Nanoseconds()) / 1000, results}
	body, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println(string(body))
	if output := os.Getenv("KUASAR_HOLDER_PERFORMANCE_OUTPUT"); output != "" {
		if !filepath.IsAbs(output) {
			t.Fatal("absolute result path required")
		}
		if err = os.WriteFile(output, append(body, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestHolderPerformanceChild(t *testing.T) {
	directory := os.Getenv("HOLDER_PERF_DIRECTORY")
	if directory == "" {
		t.Skip("performance child")
	}
	store, err := NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	record, err := store.Read("perf")
	if err != nil {
		t.Fatal(err)
	}
	file := os.NewFile(3, "inherited-perf")
	defer file.Close()
	raw, err := sparse.NewSource(io.NewSectionReader(file, 0, int64(record.Metadata.Size)), record.Metadata.Size, nil)
	if err != nil {
		t.Fatal(err)
	}
	backend := &testBackend{stream: &testStream{Source: raw}, metadata: *record.Metadata, changed: make(chan struct{}), store: store, owner: record.Owner}
	service, err := Listen(store, record.Owner, backend)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	p := service.Provider()
	if err = store.Update(record.ID, record.Owner, func(r *Record) error { r.Provider = &p; return nil }); err != nil {
		t.Fatal(err)
	}
	fmt.Println("ready")
	var b [1]byte
	os.Stdin.Read(b[:])
}
