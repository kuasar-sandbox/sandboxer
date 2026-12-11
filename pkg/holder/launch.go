package holder

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
)

// Ready is the sole stdout record of a foreground holder. A launcher consumes
// only the first complete line; stdout may remain open for the process lifetime.
type Ready struct {
	Event     string    `json:"event"`
	Directory string    `json:"checkpoint_dir"`
	Complete  bool      `json:"complete"`
	Local     int       `json:"local"`
	Pending   int       `json:"pending"`
	Provider  *Provider `json:"provider"`
}

func (r Ready) Validate() error {
	if r.Event != "ready" || !filepath.IsAbs(r.Directory) || r.Local < 0 || r.Pending < 0 || r.Local+r.Pending == 0 || r.Complete != (r.Pending == 0) || (r.Provider == nil) != r.Complete {
		return ErrProtocol
	}
	if r.Provider != nil && (r.Provider.Peer == nil || r.Provider.Peer.Validate() != nil || r.Provider.Ref == "") {
		return ErrProtocol
	}
	return nil
}

type Launch struct {
	Executable string
	Args       []string
	Files      []*os.File
	Env        []string
	Stderr     io.Writer
}

// Process owns only startup and reaping. It never ties a ready holder's lifetime
// to the runtime, a command context, a source reader, or the stdout pipe.
type Process struct {
	cmd      *exec.Cmd
	ready    chan struct{}
	result   Ready
	readyErr error
	done     chan struct{}
	exitErr  error
}

func Start(l Launch) (*Process, error) {
	if l.Executable == "" {
		return nil, errors.New("holder: launcher executable is required")
	}
	cmd := exec.Command(l.Executable, append([]string{"holder"}, l.Args...)...)
	cmd.ExtraFiles = l.Files
	cmd.Stderr = l.Stderr
	cmd.Env = l.Env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	reader, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		reader.Close()
		return nil, err
	}
	p := &Process{cmd: cmd, ready: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(p.ready)
		defer reader.Close()
		line, err := bufio.NewReaderSize(reader, MaxJSON+1).ReadSlice('\n')
		if err == nil && len(line) > MaxJSON {
			err = ErrProtocol
		}
		if err == nil {
			err = json.Unmarshal(line, &p.result)
		}
		if err == nil {
			err = p.result.Validate()
		}
		p.readyErr = err
	}()
	go func() {
		// Wait may close stdout. Let the decoder finish before reaping to
		// preserve a ready record written by an immediately completed holder.
		<-p.ready
		p.exitErr = cmd.Wait()
		close(p.done)
	}()
	return p, nil
}

func (p *Process) PID() int              { return p.cmd.Process.Pid }
func (p *Process) Done() <-chan struct{} { return p.done }
func (p *Process) ExitError() error {
	select {
	case <-p.done:
		return p.exitErr
	default:
		return errors.New("holder is still running")
	}
}
func (p *Process) WaitReady(ctx context.Context) (Ready, error) {
	select {
	case <-ctx.Done():
		return Ready{}, ctx.Err()
	case <-p.ready:
	}
	if p.readyErr != nil {
		return Ready{}, fmt.Errorf("holder ready: %w", p.readyErr)
	}
	return p.result, nil
}

// WaitExit joins the asynchronous reaper. A failed ready read and the actual
// process exit are separate events; callers must not race a nonblocking poll.
func (p *Process) WaitExit(ctx context.Context) error {
	select {
	case <-p.done:
		return p.exitErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// AbortUnregistered is reserved for a definitively rejected startup, before
// Split has committed. It must never be used to cancel a ready holder.
func (p *Process) AbortUnregistered(ctx context.Context) error {
	select {
	case <-p.ready:
		if p.readyErr == nil {
			return ErrConflict
		}
	default:
	}
	if err := p.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RecoverReady reconstructs a lost first-line notification from the exact fixed
// object set. It never creates a writer, reconnects an upstream, or settles a
// resource account. Pending providers are published only after scope separation.
// expectedPID is the launched child, or zero when reusing a competing writer.
func RecoverReady(ctx context.Context, store *Store, ids []string, expectedPID int) (Ready, error) {
	ready := Ready{Event: "ready", Directory: store.Directory}
	seen := map[string]bool{}
	for _, id := range ids {
		if seen[id] {
			continue
		}
		seen[id] = true
		r, err := store.Read(id)
		if err != nil {
			return Ready{}, err
		}
		if r.Deleted {
			return Ready{}, ErrDeleted
		}
		if r.Deleting {
			return Ready{}, ErrDeleting
		}
		if r.Complete {
			ready.Local++
			continue
		}
		p := r.Provider
		if p == nil || p.Peer == nil || expectedPID != 0 && p.Peer.PID != expectedPID || p.Ref != "@kuasar.holder."+r.Owner {
			return Ready{}, ErrUnavailable
		}
		if ready.Provider != nil && (ready.Provider.Ref != p.Ref || *ready.Provider.Peer != *p.Peer) {
			return Ready{}, ErrConflict
		}
		conn, err := dialProvider(ctx, *p)
		if err != nil {
			return Ready{}, err
		}
		conn.Close()
		ready.Provider = p
		ready.Pending++
	}
	ready.Complete = ready.Pending == 0
	return ready, ready.Validate()
}
