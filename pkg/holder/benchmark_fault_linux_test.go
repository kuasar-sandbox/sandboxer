//go:build linux

package holder

import (
	"context"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/sandboxer/pkg/uffd"
	"golang.org/x/sys/unix"
)

// Measure real first-touch faults through the production UFFD worker pool.
// Each touch uses the first page of a distinct 64 KiB window, so the ordinary
// forward prefetch cannot satisfy another measured touch. The source, offsets,
// handler, worker count and target mapping are identical for both paths.
func measureHolderFaults(t *testing.T, stream fetch.Stream, path string) holderPerformanceResult {
	t.Helper()
	const size, workers, count = 64 << 20, 16, 1024
	// Faulting Go threads retain their P while blocked in the kernel. Reserve
	// additional Ps for the handler; this does not increase available CPUs.
	previous := runtime.GOMAXPROCS(workers + 6)
	defer runtime.GOMAXPROCS(previous)
	fd, err := unix.MemfdCreate("holder-perf-target", unix.MFD_CLOEXEC)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	if err = unix.Ftruncate(fd, size); err != nil {
		t.Fatal(err)
	}
	target, err := unix.Mmap(fd, 0, size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Munmap(target)
	backend, err := unix.Mmap(fd, 0, size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Munmap(backend)
	address := uint64(uintptr(unsafe.Pointer(&target[0])))
	backendVA := uintptr(unsafe.Pointer(&backend[0]))
	raw, _, errno := unix.Syscall(unix.SYS_USERFAULTFD, uintptr(unix.O_CLOEXEC|unix.O_NONBLOCK|1), 0, 0)
	if errno != 0 {
		t.Fatalf("performance userfaultfd: %v", errno)
	}
	faultFD := int(raw)
	adopted := false
	defer func() {
		if !adopted {
			unix.Close(faultFD)
		}
	}()
	// Linux userfaultfd ABI: API + MISSING_SHMEM, then MISSING registration.
	api := [3]uint64{0xaa, 1 << 5, 0}
	if _, _, errno = unix.Syscall(unix.SYS_IOCTL, raw, 0xc018aa3f, uintptr(unsafe.Pointer(&api))); errno != 0 {
		t.Fatal(errno)
	}
	registration := [4]uint64{address, size, 1, 0}
	if _, _, errno = unix.Syscall(unix.SYS_IOCTL, raw, 0xc020aa00, uintptr(unsafe.Pointer(&registration))); errno != 0 {
		t.Fatal(errno)
	}
	addresses := uffd.NewAddressMap(size)
	if err = addresses.RegisterVMA(uffd.ProcessCH, address, size, 0); err != nil {
		t.Fatal(err)
	}
	if err = addresses.RegisterVMA(uffd.ProcessBackend, uint64(backendVA), size, 0); err != nil {
		t.Fatal(err)
	}
	source, err := uffd.NewStreamSnapshotSource(stream, size)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	handler, err := uffd.NewWithBackendUffd(faultFD, addresses, uffd.Config{
		Context: ctx, MemfdFD: fd, BackendVA: backendVA, Size: size, Source: source, NumWorkers: workers,
	})
	if err != nil {
		t.Fatal(err)
	}
	adopted = true
	defer handler.Close()
	handler.Start()
	samples := make([][]float64, workers)
	failures := make(chan error, workers)
	start := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(workers)
	done.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func(w int) {
			runtime.LockOSThread()
			defer runtime.UnlockOSThread()
			defer done.Done()
			values := make([]float64, 0, count/workers)
			ready.Done()
			<-start
			for n := 0; n < count/workers; n++ {
				// An odd multiplier permutes all 1024 windows without repetition.
				offset := ((n*workers + w) * 613 % count) * (64 << 10)
				before := time.Now()
				value := target[offset]
				elapsed := time.Since(before)
				if value != byte((offset/4096)%251) {
					failures <- fmt.Errorf("fault at %d: got %d", offset, value)
					return
				}
				values = append(values, float64(elapsed.Nanoseconds())/1000)
			}
			samples[w] = values
		}(worker)
	}
	ready.Wait()
	started := time.Now()
	close(start)
	done.Wait()
	seconds := time.Since(started).Seconds()
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}
	if err = handler.Close(); err != nil {
		t.Fatal(err)
	}
	stats := handler.Stats()
	if stats["errors"] != 0 || stats["faults_absent"] != count {
		t.Fatalf("expected %d actual first-touch faults without errors: %v", count, stats)
	}
	for n := 0; n < count; n++ {
		offset := n * (64 << 10)
		for _, value := range target[offset : offset+4096] {
			if value != byte((offset/4096)%251) {
				t.Fatalf("incorrect fault page at %d", offset)
			}
		}
	}
	all := make([]float64, 0, count)
	for _, values := range samples {
		all = append(all, values...)
	}
	sort.Float64s(all)
	return holderPerformanceResult{
		Pattern: "concurrent-fault-4k", Path: path, Workers: workers, Block: 4096, Operations: len(all),
		P50US: all[len(all)*50/100], P95US: all[len(all)*95/100], P99US: all[len(all)*99/100],
		MiBPerSecond: float64(len(all)*4096) / (1 << 20) / seconds, Faults: stats,
	}
}
