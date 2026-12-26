//go:build linux

package gvisorstate

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/kuasar-sandbox/sandboxer/pkg/memory"
	"golang.org/x/sys/unix"
)

// ErrIndeterminate means the controller cannot prove the state of the
// original instance. Fence it and reconcile before resuming or publishing.
var ErrIndeterminate = errors.New("gvisor: uncertain capture transition")

// Capture is owned by one serialized checkpoint transaction. File is a
// read-only handle. Duplicate it for the Holder before closing this object.
type Capture struct {
	File                  *os.File
	View                  *memory.CaptureView
	ConfigJSON, StateJSON []byte
	control               endpoint
	epoch                 uint64
	phase                 string
	live                  *os.File
	size                  uint64
	state                 state
	layout                *layout
}

func readOutput(f *os.File, limit int) ([]byte, error) {
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if st.Size() <= 0 || st.Size() > int64(limit) {
		return nil, errors.New("gvisor: absent or oversized capture output")
	}
	b := make([]byte, int(st.Size()))
	if _, err := f.ReadAt(b, 0); err != nil {
		return nil, err
	}
	return b, nil
}

func (c *Capture) collect(files []*os.File) error {
	st, err := files[2].Stat()
	if err != nil {
		return err
	}
	if st.Size() != 0 {
		return errors.New("gvisor: unsupported auxiliary page stream")
	}
	if c.state.Checkpoint, err = readOutput(files[0], maxBytes); err != nil {
		return err
	}
	if c.state.Meta, err = readOutput(files[1], maxBytes-len(c.state.Checkpoint)); err != nil {
		return err
	}
	st, err = c.live.Stat()
	if err != nil {
		return err
	}
	c.size = uint64(st.Size())
	if c.layout, err = decodeLayout(c.state.Meta, c.size); err != nil {
		return err
	}
	path := fmt.Sprintf("/proc/self/fd/%d", c.live.Fd())
	target, err := os.Readlink(path)
	if err != nil {
		return err
	}
	if !strings.HasPrefix(target, "/memfd:") {
		return errors.New("gvisor: retained object is not a memfd")
	}
	if _, err := unix.FcntlInt(c.live.Fd(), unix.F_GET_SEALS, 0); err != nil {
		return err
	}
	c.File, err = os.Open(path)
	return err
}

// Prepare pauses the Sentry, retains the MemoryFile and waits at the writeback
// barrier. The caller must have drained the relay and must leave the backing
// store writable until this returns. A failed prepare rolls back when safe.
func Prepare(ctx context.Context, sock string, epoch uint64) (*Capture, error) {
	if epoch == 0 {
		return nil, errors.New("gvisor: epoch must be positive")
	}
	info, err := os.Lstat(sock)
	if err != nil {
		return nil, err
	}
	c := &Capture{control: endpoint{sock, info}, epoch: epoch}
	var outputs []*os.File
	defer func() { closeFiles(outputs) }()
	for _, name := range []string{"execution", "metadata", "pages"} {
		fd, err := unix.MemfdCreate("ks-"+name, unix.MFD_CLOEXEC)
		if err != nil {
			return nil, err
		}
		outputs = append(outputs, os.NewFile(uintptr(fd), name))
	}
	_, files, err := c.control.call(ctx, "Usage.UsageFD", struct{ Version int }{1}, nil, 2)
	if err != nil {
		return nil, err
	}
	files[0].Close()
	c.live = files[1]
	if err := c.control.lifecycle(ctx, "Pause"); err != nil {
		c.Close()
		return nil, errors.Join(ErrIndeterminate, err)
	}
	c.phase = "paused"
	params := map[string]any{"Epoch": epoch, "metadata": map[string]string{"compression": "none"}, "have_pages_file": true, "Resume": true, "app_mf_exclude_committed_zero_pages": false}
	phase, _, err := c.control.call(ctx, "containerManager.KuasarPrepare", params, outputs, 0)
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	var refusal rejected
	if err != nil && !errors.As(err, &refusal) {
		// Keep all outputs alive until the original epoch is reconciled.
		phase, err = c.settle(cleanup)
		if err != nil {
			c.Close()
			return nil, errors.Join(ErrIndeterminate, err)
		}
	}
	if err == nil {
		switch phase {
		case "prepared":
			c.phase = phase
			err = c.collect(outputs)
			if err == nil {
				err = ctx.Err()
			}
		case "failed":
			err = errors.New("gvisor: capture failed")
		default:
			c.Close()
			return nil, fmt.Errorf("%w: unexpected prepare phase %q", ErrIndeterminate, phase)
		}
	}
	if err != nil {
		rollback := c.Abort(cleanup)
		c.Close()
		return nil, errors.Join(err, rollback)
	}
	return c, nil
}

// Abort reopens the original instance. Roll back the disk freeze first.
func (c *Capture) Abort(ctx context.Context) error {
	switch c.phase {
	case "aborted":
		return nil
	case "prepared":
		phase, err := c.decision(ctx, "abort")
		if err != nil || phase == "aborting" {
			phase, err = c.settle(ctx)
		}
		if err != nil || phase != "aborted" {
			return errors.Join(ErrIndeterminate, err, fmt.Errorf("gvisor: abort phase %q", phase))
		}
	case "paused":
	default:
		return fmt.Errorf("gvisor: cannot abort %q", c.phase)
	}
	// Never repeat a non-idempotent outer resume after a dropped response.
	c.phase = "resuming"
	if err := c.control.lifecycle(ctx, "Resume"); err != nil {
		return errors.Join(ErrIndeterminate, err)
	}
	c.phase = "aborted"
	return nil
}

// Retire is called only after durable group commit and readable handoff.
// Reap the source instance before Seal. Retire does not delete it.
func (c *Capture) Retire(ctx context.Context) error {
	if c.phase == "retiring" {
		return nil
	}
	if c.phase != "prepared" {
		return fmt.Errorf("gvisor: cannot retire %q", c.phase)
	}
	phase, err := c.decision(ctx, "retire")
	if err != nil {
		phase, err = c.settle(ctx)
	}
	if err != nil || phase != "retiring" {
		return errors.Join(ErrIndeterminate, err, fmt.Errorf("gvisor: retire phase %q", phase))
	}
	c.phase = phase
	return nil
}

func (c *Capture) seal(bits int) error {
	if c.live == nil {
		return os.ErrClosed
	}
	current, err := unix.FcntlInt(c.live.Fd(), unix.F_GET_SEALS, 0)
	if err != nil {
		return err
	}
	if current&bits != bits {
		if _, err = unix.FcntlInt(c.live.Fd(), unix.F_ADD_SEALS, bits); err != nil {
			return err
		}
	}
	st, err := c.live.Stat()
	if err != nil {
		return err
	}
	if uint64(st.Size()) != c.size {
		return errLayout
	}
	return nil
}

// SealGeometry is irreversible. Apply at the Holder handoff for a fixed
// MemoryFile domain, not while still negotiating a cancellable prepare.
func (c *Capture) SealGeometry() error {
	if c.phase != "prepared" && c.phase != "retiring" {
		return errors.New("gvisor: memory is not frozen")
	}
	return c.seal(unix.F_SEAL_GROW | unix.F_SEAL_SHRINK)
}

// Seal completes immutability after the last writable mapping disappears.
func (c *Capture) Seal() error {
	if c.phase != "retiring" {
		return errors.New("gvisor: seal requires retirement")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return c.sealRetired(ctx)
}

// Reaping the runsc client can precede the last writable mapping going
// away. Retry only that transient condition. Never resume a committed epoch.
func (c *Capture) sealRetired(ctx context.Context) error {
	const required = unix.F_SEAL_GROW | unix.F_SEAL_SHRINK | unix.F_SEAL_WRITE | unix.F_SEAL_SEAL
	for {
		err := c.seal(required)
		if err == nil {
			got, e := unix.FcntlInt(c.live.Fd(), unix.F_GET_SEALS, 0)
			if e != nil {
				return fmt.Errorf("gvisor: verify retired MemoryFile: %w", e)
			}
			if got&required != required {
				return fmt.Errorf("gvisor: incomplete retired MemoryFile seals %#x", got)
			}
			return nil
		}
		if !errors.Is(err, unix.EBUSY) {
			return fmt.Errorf("gvisor: seal retired MemoryFile: %w", err)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("gvisor: seal retired MemoryFile: %w", errors.Join(err, ctx.Err()))
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// Close drops local handles. It never chooses a transaction outcome.
func (c *Capture) Close() error {
	var err error
	if c.File != nil {
		err = c.File.Close()
		c.File = nil
	}
	if c.live != nil {
		err = errors.Join(err, c.live.Close())
		c.live = nil
	}
	return err
}
