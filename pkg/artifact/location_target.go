package artifact

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/readerr"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/internal/readretry"
	"golang.org/x/sys/unix"
)

// locationPublishTarget is deliberately independent from snapshot.FileSink.
// FileSink is a node-local capture sink whose same-directory temporary file is
// committed with an atomic no-replace rename. A named location is a shared
// immutable-object target: it determines the canonical identity without a
// target write, exclusively creates the content-addressed final, and encodes
// directly into that final exactly once. Fresh and reused finals are reopened
// without following symlinks and fully validated before publication succeeds.
type locationPublishTarget struct {
	location  string
	directory string
	codec     tarstream.Codec
	required  bool
	logf      func(string, ...any)

	fs       locationFileSystem
	retry    locationRetryPolicy
	validate locationValidator
}

// TarstreamMemoryBudget identifies the index limits used for a generated Snapshot.
func (*locationPublishTarget) TarstreamMemoryBudget() bool { return true }

type locationRetryPolicy struct {
	window  time.Duration
	initial time.Duration
	maximum time.Duration
}

var defaultLocationRetryPolicy = locationRetryPolicy{
	// A large snapshot can remain partial for substantially longer than a
	// sub-second corruption probe on a shared filesystem. Keep the wait finite,
	// but long enough for a healthy concurrent writer to make useful progress.
	window:  2 * time.Minute,
	initial: 25 * time.Millisecond,
	maximum: time.Second,
}

type locationValidator func(
	context.Context,
	locationReadFile,
	os.FileInfo,
	string,
	uint64,
	string,
	string,
) error

type locationWriteFile interface {
	io.Writer
	Stat() (os.FileInfo, error)
	Chmod(os.FileMode) error
	Close() error
}

type locationReadFile interface {
	io.Reader
	io.ReaderAt
	io.Seeker
	Stat() (os.FileInfo, error)
	Close() error
}

type locationFileSystem interface {
	createExclusive(string) (locationWriteFile, error)
	openNoFollow(string) (locationReadFile, error)
	lstat(string) (os.FileInfo, error)
	remove(string) error
}

type osLocationFileSystem struct{}

func (osLocationFileSystem) createExclusive(path string) (locationWriteFile, error) {
	return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
}

func (osLocationFileSystem) openNoFollow(path string) (locationReadFile, error) {
	// O_NONBLOCK makes an unexpected FIFO fail closed at fstat instead of
	// waiting for a writer. It has no effect on regular-file reads.
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

func (osLocationFileSystem) lstat(path string) (os.FileInfo, error) {
	return os.Lstat(path)
}

func (osLocationFileSystem) remove(path string) error { return os.Remove(path) }

func newLocationPublishTarget(location, directory string, codec tarstream.Codec, required bool, logf func(string, ...any)) *locationPublishTarget {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &locationPublishTarget{
		location: location, directory: directory, codec: codec, required: required, logf: logf,
		fs: osLocationFileSystem{}, retry: defaultLocationRetryPolicy,
	}
}

func (t *locationPublishTarget) Put(ctx context.Context, role LogicalRole, source sparse.Source) (string, error) {
	prepared, ok := source.(*tarstream.Prepared)
	if !ok || prepared == nil {
		return "", tarstream.ErrInvalidDigest
	}
	return t.putPrepared(ctx, role, prepared)
}

func (t *locationPublishTarget) putPrepared(ctx context.Context, role LogicalRole, source *tarstream.Prepared) (string, error) {
	if t.required && t.codec == nil {
		return "", fmt.Errorf("publish location %s: required policy has no codec", role)
	}
	payload, err := locationPayloadName(role)
	if err != nil {
		return "", err
	}

	if source == nil || source.Name() != payload {
		return "", tarstream.ErrInvalidDigest
	}
	scheme, digest, err := source.CarrierDigest(t.writeOptions()...)
	if err != nil {
		return "", fmt.Errorf("publish location %s: carrier identity: %w", role, err)
	}
	basename := digest + "." + payload
	ref := manifest.Ref{
		Scheme: manifest.RefSchemeFile, Path: basename,
		DigestScheme: scheme, Digest: digest, Location: t.location,
	}
	if err := ref.Validate(); err != nil {
		return "", err
	}
	destination := filepath.Join(t.directory, basename)
	if err := ensurePublishDirectory(t.directory); err != nil {
		return "", err
	}

	for {
		if err := ctx.Err(); err != nil {
			return "", fmt.Errorf("publish location %s: %w", role, err)
		}
		created, err := t.fs.createExclusive(destination)
		if err != nil {
			if !os.IsExist(err) {
				return "", fmt.Errorf("publish location %s: create final exclusively: %w", role, err)
			}
			err = t.reuseExisting(ctx, destination, payload, source.Size(), scheme, digest)
			if errors.Is(err, errLocationFinalVanished) {
				continue
			}
			if err != nil {
				return "", fmt.Errorf("publish location %s: %w", role, err)
			}
			t.logf("publish: %s -> %s (reused)", role, ref.String())
			return ref.String(), nil
		}
		if err := t.publishFresh(ctx, created, destination, payload, source, scheme, digest); err != nil {
			return "", fmt.Errorf("publish location %s: %w", role, err)
		}
		t.logf("publish: %s -> %s", role, ref.String())
		return ref.String(), nil
	}
}

func (*locationPublishTarget) Close() error { return nil }

func locationPayloadName(role LogicalRole) (string, error) {
	switch role {
	case RoleImage:
		return "image", nil
	case RoleOverlay:
		return "overlay", nil
	case RoleSandbox:
		return "sandbox", nil
	case RoleSnapshot:
		return "snapshot", nil
	default:
		return "", fmt.Errorf("unsupported publish role %q", role)
	}
}

func (t *locationPublishTarget) publishFresh(
	ctx context.Context,
	created locationWriteFile,
	destination string,
	payload string,
	source *tarstream.Prepared,
	scheme string,
	digest string,
) error {
	var planned int64
	return t.commitFreshLocationFile(
		ctx,
		created,
		destination,
		func(file locationWriteFile) error {
			plan, err := source.Plan(ctx, t.writeOptions()...)
			if err != nil {
				return fmt.Errorf("plan final: %w", err)
			}
			planned = plan.Size()
			counter := &locationWriteCounter{dst: file}
			buffer := bufio.NewWriterSize(counter, 256<<10)
			if err := plan.WriteTo(ctx, buffer); err != nil {
				return fmt.Errorf("write final: %w", err)
			}
			if err := buffer.Flush(); err != nil {
				return fmt.Errorf("flush final: %w", err)
			}
			if counter.written != planned {
				return fmt.Errorf("write final: wrote %d of %d bytes: %w", counter.written, planned, io.ErrShortWrite)
			}
			return ctx.Err()
		},
		func(ctx context.Context, file locationReadFile, info os.FileInfo) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			// The declared identity is not a verification of the written data.
			if err := t.validateOpenedFinal(ctx, file, info, payload, source.Size(), scheme, digest); err != nil {
				// Only a confirmed short read authorizes cleanup. A digest,
				// policy, or source mismatch can describe a complete file that
				// another publisher has already accepted.
				if isLocationFinalShortRead(err) {
					return errors.Join(errLocationFinalIncomplete, fmt.Errorf("validate final: %w", err))
				}
				return fmt.Errorf("validate final: %w", err)
			}
			if info.Size() != planned {
				return fmt.Errorf("%w: final size %d, expected %d", errLocationFinalMismatch, info.Size(), planned)
			}
			return nil
		},
	)
}

type locationWriteCounter struct {
	dst     io.Writer
	written int64
}

func (c *locationWriteCounter) Write(b []byte) (int, error) {
	n, err := c.dst.Write(b)
	c.written += int64(n)
	if n != len(b) && err == nil {
		err = io.ErrShortWrite
	}
	return n, err
}

func (t *locationPublishTarget) commitFreshLocationFile(
	ctx context.Context,
	created locationWriteFile,
	destination string,
	write func(locationWriteFile) error,
	validate func(context.Context, locationReadFile, os.FileInfo) error,
) (retErr error) {
	ownedInfo, err := created.Stat()
	if err != nil {
		// Without fstat identity, path-based removal could delete a replacement.
		// Leave the unknown entry for explicit cleanup rather than guessing.
		return fmt.Errorf("stat exclusively-created final: %w", errors.Join(err, created.Close()))
	}
	owned := true
	// Once writing starts, errors alone cannot prove that the final is partial:
	// another publisher may already have read and accepted every byte.
	incomplete := false
	closed := false
	closeCreated := func() error {
		if closed {
			return nil
		}
		closed = true
		return created.Close()
	}
	var guard, verifier locationReadFile
	guardClosed, verifierClosed := false, false
	closeGuard := func() error {
		if guard == nil || guardClosed {
			return nil
		}
		guardClosed = true
		return guard.Close()
	}
	closeVerifier := func() error {
		if verifier == nil || verifierClosed {
			return nil
		}
		verifierClosed = true
		return verifier.Close()
	}
	defer func() {
		// Remove while every fd that was successfully opened still pins the
		// original inode. Closing first would allow inode-number reuse to make a
		// replacement appear owned to os.SameFile.
		if owned && incomplete {
			if cleanupErr := t.removeOwned(destination, ownedInfo); cleanupErr != nil {
				retErr = errors.Join(retErr, fmt.Errorf("remove owned incomplete final: %w", cleanupErr))
			}
		}
		retErr = errors.Join(retErr, closeVerifier(), closeGuard(), closeCreated())
	}()
	if err := created.Chmod(0o644); err != nil {
		incomplete = ownedInfo.Size() == 0 // No write has been attempted.
		return fmt.Errorf("set final permissions: %w", err)
	}
	completionErr := write(created)
	fail := func(err error) error { return errors.Join(completionErr, err) }
	// The fresh final is intentionally not fsynced, and the parent directory is
	// never synced: publication defines logical completion, not stable-storage
	// durability. Readers (including cross-process validators) are served
	// correctly from the page cache. See #184.
	// Keep the owned fd open until the namespace check completes. Otherwise an
	// unlink after Close could recycle its inode number and let a replacement
	// satisfy os.SameFile.
	current, err := t.fs.lstat(destination)
	if os.IsNotExist(err) {
		owned = false
		return fail(errors.Join(errLocationFinalVanished, err))
	}
	if err != nil {
		// Path ownership is unknown. Preserve the entry rather than risk deleting
		// another publisher's path.
		owned = false
		return fail(fmt.Errorf("stat fresh final path: %w", err))
	}
	if !os.SameFile(ownedInfo, current) {
		owned = false
		return fail(fmt.Errorf("%w: path changed after write", errLocationFinalVanished))
	}
	// Pin the exclusively-created inode before closing the write fd. The guard
	// is metadata-only; content is consumed once through the verifier opened
	// after Close, as required by the publication contract.
	guard, err = t.fs.openNoFollow(destination)
	if err != nil {
		return fail(fmt.Errorf("open fresh final guard: %w", err))
	}
	guardInfo, err := guard.Stat()
	if err != nil {
		return fail(fmt.Errorf("stat fresh final guard: %w", err))
	}
	if !guardInfo.Mode().IsRegular() || !os.SameFile(ownedInfo, guardInfo) {
		owned = false
		return fail(fmt.Errorf("%w: guarded path changed after write", errLocationFinalVanished))
	}
	if err := closeCreated(); err != nil {
		completionErr = errors.Join(completionErr, fmt.Errorf("close final: %w", err))
	}
	verifier, err = t.fs.openNoFollow(destination)
	if err != nil {
		return fail(fmt.Errorf("reopen final for validation: %w", err))
	}
	verifierInfo, err := verifier.Stat()
	if err != nil {
		return fail(fmt.Errorf("stat reopened final: %w", err))
	}
	if !verifierInfo.Mode().IsRegular() || !os.SameFile(guardInfo, verifierInfo) {
		owned = false
		return fail(fmt.Errorf("%w: final changed while reopening", errLocationFinalVanished))
	}
	if verifierInfo.Size() == 0 {
		incomplete = true
		return fail(fmt.Errorf("%w: empty final", errLocationFinalIncomplete))
	}
	if err := ctx.Err(); err != nil {
		// Do not start an unbounded recovery read after request cancellation.
		return fail(err)
	}
	if err := validate(ctx, verifier, verifierInfo); err != nil {
		incomplete = errors.Is(err, errLocationFinalIncomplete)
		return fail(err)
	}
	current, err = t.fs.lstat(destination)
	if os.IsNotExist(err) {
		owned = false
		return fail(errors.Join(errLocationFinalVanished, err))
	}
	if err != nil {
		owned = false
		return fail(fmt.Errorf("stat validated final path: %w", err))
	}
	if !os.SameFile(verifierInfo, current) {
		owned = false
		return fail(fmt.Errorf("%w: path changed during validation", errLocationFinalVanished))
	}
	owned = false
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	if errors.Is(completionErr, errLocationPublicationSource) {
		// Content validation does not waive source or request preconditions.
		return completionErr
	}
	if err := errors.Join(closeVerifier(), closeGuard()); err != nil {
		return fail(fmt.Errorf("close final validation descriptors: %w", err))
	}
	if completionErr != nil && t.logf != nil {
		t.logf("publish: final validated after write/close error: %v", completionErr)
	}
	return nil
}

var (
	errLocationFinalMismatch     = errors.New("location final mismatch")
	errLocationFinalNonRegular   = errors.New("location final is not a regular file")
	errLocationFinalVanished     = errors.New("location final vanished")
	errLocationFinalIncomplete   = errors.New("location final is incomplete")
	errLocationPublicationSource = errors.New("location publication source failed")
)

func isLocationFinalShortRead(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var pathErr *os.PathError
	var syscallErr *os.SyscallError
	var errno syscall.Errno
	if errors.As(err, &pathErr) || errors.As(err, &syscallErr) || errors.As(err, &errno) {
		return false
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func (t *locationPublishTarget) reuseExisting(ctx context.Context, path, payload string, logicalSize uint64, scheme, digest string) error {
	started := time.Now()
	delay := t.retry.initial
	if delay <= 0 {
		delay = time.Millisecond
	}
	maximum := t.retry.maximum
	if maximum < delay {
		maximum = delay
	}
	window := t.retry.window
	if window <= 0 {
		window = delay
	}

	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := t.validateFinal(ctx, path, payload, logicalSize, scheme, digest)
		if err == nil {
			return nil
		}
		if os.IsNotExist(err) {
			return errors.Join(errLocationFinalVanished, err)
		}
		if errors.Is(err, errLocationFinalVanished) {
			return err
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		if errors.Is(err, errLocationFinalNonRegular) || !isRetryableLocationMismatch(err) {
			return fmt.Errorf("validate existing content-addressed final: %w", err)
		}
		lastErr = err
		remaining := window - time.Since(started)
		if remaining <= 0 {
			return stableInvalidLocationFinal(lastErr)
		}
		wait := min(delay, remaining)
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return ctx.Err()
		case <-timer.C:
		}
		if delay < maximum {
			delay = min(delay*2, maximum)
		}
	}
}

func stableInvalidLocationFinal(cause error) error {
	return fmt.Errorf(
		"existing content-addressed final is incomplete or invalid; cleanup/repair is required before retry: %w",
		cause,
	)
}

func isRetryableLocationMismatch(err error) bool {
	for _, mismatch := range []error{
		errLocationFinalMismatch,
		io.EOF,
		io.ErrUnexpectedEOF,
		tarstream.ErrCodecRequired,
		tarstream.ErrPlaintextForbidden,
		tarstream.ErrUnsupportedVersion,
		tarstream.ErrMalformedEnvelope,
		tarstream.ErrAuthentication,
		tarstream.ErrDigestMismatch,
		tarstream.ErrInvalidCanonicalTarstream,
		tarstream.ErrUnsupportedEncoding,
		tarstream.ErrNotFound,
	} {
		if errors.Is(err, mismatch) {
			return true
		}
	}
	return false
}

func (t *locationPublishTarget) validateFinal(ctx context.Context, path, payload string, logicalSize uint64, scheme, digest string) (retErr error) {
	file, err := t.fs.openNoFollow(path)
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return fmt.Errorf("%w: symlink", errLocationFinalNonRegular)
		}
		if info, statErr := t.fs.lstat(path); statErr == nil && !info.Mode().IsRegular() {
			return fmt.Errorf("%w: mode %s", errLocationFinalNonRegular, info.Mode())
		}
		return err
	}
	defer func() { retErr = errors.Join(retErr, file.Close()) }()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: mode %s", errLocationFinalNonRegular, info.Mode())
	}
	if err := t.validateOpenedFinal(ctx, file, info, payload, logicalSize, scheme, digest); err != nil {
		return err
	}
	current, err := t.fs.lstat(path)
	if os.IsNotExist(err) {
		return errors.Join(errLocationFinalVanished, err)
	}
	if err != nil {
		return err
	}
	if !os.SameFile(info, current) {
		return fmt.Errorf("%w: path changed during validation", errLocationFinalVanished)
	}
	return nil
}

func (t *locationPublishTarget) validateOpenedFinal(ctx context.Context, file locationReadFile, info os.FileInfo, payload string, logicalSize uint64, scheme, digest string) error {
	if t.validate != nil {
		return t.validate(ctx, file, info, payload, logicalSize, scheme, digest)
	}
	options := []tarstream.ReadOption{tarstream.WithExpectedDigest(scheme, digest)}
	if t.codec != nil {
		// A codec-backed target always writes ciphertext, including under auto.
		// Plaintext at the keyed final name must never satisfy reuse.
		options = append([]tarstream.ReadOption{tarstream.WithCodec(t.codec, true)}, options...)
	}
	source, name, err := tarstream.SourceFromContext(ctx, file, payload, options...)
	if err != nil {
		return classifyLocationContentError(err)
	}
	if name != payload {
		return fmt.Errorf("%w: payload name %q", errLocationFinalMismatch, name)
	}
	if source.Size() != logicalSize {
		return fmt.Errorf("%w: logical size", errLocationFinalMismatch)
	}
	if err := consumeLocationSource(ctx, source); err != nil {
		return classifyLocationContentError(err)
	}
	return nil
}

func classifyLocationContentError(err error) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	// os.File surfaces filesystem failures as PathError/SyscallError or an
	// errno. They are operational failures, not evidence that the immutable
	// content is corrupt, and must not enter the stable-invalid retry category.
	var pathErr *os.PathError
	var syscallErr *os.SyscallError
	var errno syscall.Errno
	if errors.As(err, &pathErr) || errors.As(err, &syscallErr) || errors.As(err, &errno) {
		return err
	}
	return errors.Join(errLocationFinalMismatch, err)
}

func (t *locationPublishTarget) writeOptions() []tarstream.WriteOption {
	if t.codec == nil {
		return nil
	}
	return []tarstream.WriteOption{tarstream.WithCodec(t.codec, t.required)}
}

func (t *locationPublishTarget) removeOwned(path string, owned os.FileInfo) error {
	current, err := t.fs.lstat(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !os.SameFile(owned, current) {
		return nil
	}
	return t.fs.remove(path)
}

func consumeLocationSource(ctx context.Context, source sparse.Source) error {
	buffer := make([]byte, 128*1024)
	for offset := uint64(0); offset < source.Size(); {
		if err := ctx.Err(); err != nil {
			return err
		}
		var run sparse.Run
		err := readretry.Do(ctx, func() error {
			var err error
			run, err = carrier.RunAtContext(ctx, source, offset, source.Size()-offset)
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return readerr.Mark(err, false)
			}
			return err
		})
		if err != nil {
			return err
		}
		if run == nil || run.Offset() != offset || run.End() <= offset || run.End() > source.Size() {
			return readerr.Mark(fmt.Errorf("invalid sparse run at offset %d", offset), false)
		}
		kind, end := run.Kind(), run.End()
		if kind != sparse.Hole {
			for position := offset; position < end; {
				chunk := min(uint64(len(buffer)), end-position)
				_, readErr := readretry.ReadAt(ctx, int(chunk), func() (int, error) { return source.ReadAt(ctx, buffer[:int(chunk)], position) })
				if readErr != nil {
					return readErr
				}
				position += chunk
			}
		}
		offset = end
	}
	return nil
}
