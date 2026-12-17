package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/kuasar-sandbox/sandboxer/pkg/checkpoint"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

type holderStrings []string

func (v *holderStrings) String() string     { return fmt.Sprint([]string(*v)) }
func (v *holderStrings) Set(s string) error { *v = append(*v, s); return nil }

func holderCmd(args []string) int {
	fs := flag.NewFlagSet("holder", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	dir := fs.String("checkpoint-dir", "", "required checkpoint directory")
	mode := fs.String("mode", "local", "Live receive format: local or bundle")
	legacy := fs.String("checkpoint-mode", "", "deprecated: old Holder handoff format. For Live use --mode")
	manifestPath := fs.String("manifest-config", "", "storage and customer-key configuration")
	captureID := fs.String("checkpoint-ref", "", "exact committed whole-capture ID")
	directoryFD := fs.String("directory-from", "", "inherited directory ownership FD")
	var diskFD holderStrings
	fs.Var(&diskFD, "disk-from", "DIFF_ID:DATA_FD:LOCK_FD:DIRTY_FD, repeat for each pending disk")
	var upstream, refs, memFD, memRef holderStrings
	fs.Var(&upstream, "live-from", "one [NAME=]uds:/path, tcp:host:port or fd:N upstream")
	fs.Var(&refs, "live-ref", "complete fixed same-source reference list; repeat for each artifact")
	fs.Var(&memFD, "mem-from", "one inherited read-only frozen memfd, FD >= 3")
	fs.Var(&memRef, "mem-ref", "exact committed immutable MEM_ID")
	ctl := fs.String("resource-ctl", "", "resource coordinator socket (managed memfd only)")
	cid := fs.String("resource-id", "", "preallocated holder CID")
	from := fs.String("resource-from", "", "source runtime CID; does not authorize Split")
	automatic := fs.Bool("automatic", false, "launcher invocation: never recreate deleted objects")
	fs.Bool("json", false, "write one ready JSON line on stdout (also the default)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	fail := func(code int, err error) int { fmt.Fprintln(os.Stderr, "holder:", err); return code }
	// Reject conflicting or inapplicable options before reading a checkpoint,
	// creating its member records, adopting inherited FDs or connecting upstream.
	managed := *ctl != "" || *cid != "" || *from != ""
	var explicit, old bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "mode":
			explicit = true
		case "checkpoint-mode":
			old = true
		}
	})
	if explicit && (len(upstream) != 1 || len(refs) == 0 || *captureID != "" || *directoryFD != "" || len(diskFD) > 0 || len(memFD) > 0 || len(memRef) > 0 || managed) {
		return fail(2, errors.New("--mode requires a Live source"))
	}
	if old {
		if explicit && *mode != *legacy {
			return fail(2, errors.New("conflicting --mode and --checkpoint-mode"))
		}
		*mode = *legacy
	}
	if *mode != "local" && *mode != "bundle" {
		return fail(2, errors.New("expected local or bundle"))
	}
	if old {
		fmt.Fprintln(os.Stderr, "holder: --checkpoint-mode is deprecated. Use --mode for Live and omit the option for new checkpoints.")
	}
	var group *checkpoint.Manifest
	if *captureID != "" {
		directory, err := filepath.Abs(*dir)
		if err != nil || *dir == "" {
			return fail(2, holder.ErrProtocol)
		}
		g, _, err := checkpoint.Read(directory, *captureID)
		if err != nil {
			return fail(1, err)
		}
		if err = g.EnsureMembers(directory); err != nil {
			return fail(1, err)
		}
		group = &g
		if g.Memory != nil && len(memRef) == 0 {
			memRef = holderStrings{g.Memory.ID}
		}
		if (g.Memory == nil) != (len(memFD) == 0 && len(memRef) == 0) || g.Memory != nil && (len(memRef) != 1 || memRef[0] != g.Memory.ID) {
			return fail(2, holder.ErrConflict)
		}
	} else if *directoryFD != "" || len(diskFD) != 0 {
		return fail(2, holder.ErrProtocol)
	}
	memory := len(memFD) != 0 || len(memRef) != 0
	if fs.NArg() != 0 || *dir == "" ||
		memory && ((group == nil && len(memFD) != 1 || len(memFD) > 1) || len(memRef) != 1 || len(upstream) != 0 || len(refs) != 0) ||
		group != nil && (len(upstream) != 0 || len(refs) != 0) ||
		!memory && group == nil && (len(upstream) != 1 || len(refs) == 0) ||
		managed && (!memory || *ctl == "" || !resource.ValidClientID(*cid) || !resource.ValidClientID(*from) || *cid == *from) {
		return fail(2, errors.New("choose one memfd with MEM_ID, or one Live upstream with its complete refs; resource parameters are all-or-none and memfd-only"))
	}
	directory, err := filepath.Abs(*dir)
	if err != nil {
		return fail(2, err)
	}
	var file *os.File
	var input live.Input
	var object memorycheckpoint.FrozenObject
	if memory {
		if len(memFD) != 0 {
			n, err := strconv.Atoi(memFD[0])
			if err != nil || n < 3 {
				return fail(2, errors.New("--mem-from must be an inherited FD >= 3"))
			}
			file = os.NewFile(uintptr(n), "holder-frozen-source")
			defer file.Close()
		}
		object, _, err = memorycheckpoint.ReadObject(directory, memRef[0])
		if err != nil {
			return fail(1, err)
		}
		if (object.SourceClientID != "") != managed {
			return fail(2, errors.New("managed frozen source requires its complete resource identity"))
		}
		if managed {
			socket, err := resource.CanonicalSocketPath(*ctl)
			if err != nil {
				return fail(2, err)
			}
			if socket != object.ControllerSocket || *from != object.SourceClientID {
				return fail(2, holder.ErrConflict)
			}
		}
	} else if group == nil {
		input, err = live.ParseInput(upstream[0])
		if err != nil {
			return fail(2, err)
		}
		if input.Endpoint.Network == "fd" {
			file = os.NewFile(uintptr(input.Endpoint.FD), "holder-live-source")
			defer file.Close()
		}
	}
	owner := *cid
	if owner == "" {
		owner, err = resource.NewClientID()
		if err != nil {
			return fail(1, err)
		}
	}
	cfg, err := config.LoadManifestConfig(*manifestPath)
	if err != nil {
		return fail(2, err)
	}
	storage, err := newCLIStorage(cfg)
	if err != nil {
		return fail(1, err)
	}
	defer storage.Close()
	store, err := holder.NewStore(directory)
	if err != nil {
		return fail(1, err)
	}
	ctx := context.Background()
	var tasks []holder.Task
	memoryPending := memory
	if group != nil {
		inputs, closeInputs, err := checkpointHolderInputs(*group, *directoryFD, diskFD, file)
		defer closeInputs()
		if err != nil {
			return fail(2, err)
		}
		inputs.Memory = file
		var cleanup func() error
		tasks, cleanup, err = storage.HolderCheckpointTasks(ctx, directory, group.ID, owner, *mode, inputs)
		if err != nil {
			return fail(1, err)
		}
		defer cleanup()
		if err = closeInputs(); err != nil {
			return fail(1, err)
		}
		if memory {
			for _, task := range tasks {
				if task.Record.ID == memRef[0] {
					memoryPending = !task.Record.Complete
				}
			}
		}
	} else if memory {
		task, err := storage.HolderMemoryTask(directory, owner, memRef[0], *mode, file)
		if err != nil {
			return fail(1, err)
		}
		tasks = []holder.Task{task}
	} else {
		files := map[int]*os.File{}
		if file != nil {
			files[input.Endpoint.FD] = file
		}
		var sources *live.SourceSet
		tasks, sources, err = storage.HolderLiveTasks(ctx, directory, owner, *mode, input, refs, files)
		if err != nil {
			return fail(1, err)
		}
		if sources != nil {
			defer sources.Close()
			// NewSourceSet now owns a duplicate. Do not extend the upstream
			// lifetime beyond its close, even while returning holder status.
			if file != nil {
				_ = file.Close()
			}
		}
	}
	var account *resource.HolderClient
	var releaseOnce sync.Once
	var releaseErr error
	releaseMemory := func() error {
		releaseOnce.Do(func() {
			if account != nil {
				releaseErr = account.Release(ctx)
			}
		})
		return releaseErr
	}
	if group != nil && memoryPending {
		for i := range tasks {
			if tasks[i].Record.ID == memRef[0] {
				tasks[i].Released = releaseMemory
			}
		}
	}
	runtime, err := holder.NewRuntime(store, owner, tasks, !*automatic)
	if err != nil {
		if errors.Is(err, holder.ErrInUse) {
			return fail(3, err)
		}
		return fail(1, err)
	}
	if group != nil {
		if err = runtime.PrepareSources(ctx); err != nil {
			runtime.AbortStartup()
			return fail(1, err)
		}
	}
	if err = runtime.PrepareListener(); err != nil {
		runtime.AbortStartup()
		return fail(1, err)
	}
	// Signals request graceful completion. They never synthesize DELETE or
	// cancel a retained source while its localization is still outstanding.
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)
	if runtime.Pending != 0 && managed && memoryPending {
		account, err = resource.NewHolderClient(ctx, *ctl, owner, *from, object.Producer)
		if err != nil {
			runtime.AbortStartup()
			return fail(1, err)
		}
		a, err := account.WaitSplit(ctx)
		if err != nil {
			runtime.AbortStartup()
			account.Client.Close()
			account.Lease.Leave()
			return fail(1, err)
		}
		// The resource transaction is already durable. Separation failures
		// preserve its one charge and source; retry without rolling back Q.
		for {
			attempt, cancel := context.WithTimeout(ctx, 15*time.Second)
			err = resource.DetachHolder(attempt, a)
			cancel()
			if err == nil {
				break
			}
			log.Printf("holder separation pending: %v", err)
			time.Sleep(time.Second)
		}
	}
	if runtime.Pending != 0 && (!managed || !memoryPending) {
		attempt, cancel := context.WithTimeout(ctx, 15*time.Second)
		err = resource.DetachUnmanagedHolder(attempt, owner)
		cancel()
		if err != nil {
			runtime.AbortStartup()
			return fail(1, err)
		}
	}
	if (runtime.Pending == 0 || !memoryPending) && file != nil {
		file.Close()
	}
	for {
		err = runtime.PublishProvider()
		if err == nil || errors.Is(err, holder.ErrDeleting) || errors.Is(err, holder.ErrDeleted) {
			// Run executes an already committed deletion without publishing a
			// provider; managed cleanup still settles through account.Release.
			break
		}
		if account == nil {
			runtime.AbortStartup()
			return fail(1, err)
		}
		log.Printf("holder provider publication pending: %v", err)
		time.Sleep(time.Second)
	}
	ready := holder.Ready{Event: "ready", Directory: directory, Complete: runtime.Pending == 0, Local: runtime.Local, Pending: runtime.Pending, Provider: runtime.Provider()}
	if err = json.NewEncoder(os.Stdout).Encode(ready); err != nil {
		log.Printf("holder ready output: %v; committed work continues", err)
	}
	err = runtime.Run()
	if file != nil {
		file.Close()
	}
	if account != nil {
		err = errors.Join(err, releaseMemory())
	}
	if err != nil {
		return fail(1, err)
	}
	select {
	case sig := <-signals:
		if sig == os.Interrupt {
			return 130
		}
		return 143
	default:
		return 0
	}
}
