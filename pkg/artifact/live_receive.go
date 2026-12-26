package artifact

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/sandboxer/internal/carrier"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandboxfile"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshot"
	"github.com/kuasar-sandbox/sandboxer/pkg/snapshotfile"
)

// LiveReceived is private completion evidence, not a durable acknowledgement.
// Digest is the plaintext logical D if the normal encoding pass produced it.
// An unconstrained Bundle does not run an additional logical digest calculation.
type LiveReceived struct {
	Input    string        `json:"input"`
	LocalRef string        `json:"local_ref"`
	Metadata live.Metadata `json:"metadata"`
	Digest   string        `json:"digest,omitempty"`
	KeyID    string        `json:"key_id"`
}

func liveKeyID(key [32]byte) string {
	h := hmac.New(sha256.New, key[:])
	h.Write([]byte("kuasar/live/key-identity/v1"))
	return hex.EncodeToString(h.Sum(nil))
}

func checkLiveDigest(ref manifest.Ref, digest [32]byte, key [32]byte) error {
	actual := digest[:]
	if ref.DigestScheme == "hmac" {
		h := hmac.New(sha256.New, key[:])
		h.Write(digest[:])
		actual = h.Sum(nil)
	}
	if ref.DigestScheme != "" {
		expected, err := hex.DecodeString(ref.Digest)
		if err != nil || !hmac.Equal(expected, actual) {
			return fmt.Errorf("Live object %s: %w, declared %s constraint failed", ref.Service().String(), holder.ErrIntegrity, ref.DigestScheme)
		}
	}
	return nil
}

// VerifyLiveReuse uses existing evidence only. A missing digest is an explicit
// failure; this method never opens a file, scans payload or starts a download.
func VerifyLiveReuse(evidence LiveReceived, input manifest.Ref, key [32]byte) error {
	original, err := manifest.ParseRef(evidence.Input)
	if err != nil || original.Scheme != manifest.RefSchemeLive || input.Scheme != manifest.RefSchemeLive || original.Path != input.Path {
		return errors.New("Live local binding locator mismatch")
	}
	if evidence.KeyID != liveKeyID(key) {
		return errors.New("Live local binding key identity mismatch")
	}
	if evidence.Metadata.Ref != original.Service().String() || evidence.Metadata.Validate() != nil {
		return errors.New("Live local binding metadata mismatch")
	}
	if input.DigestScheme == "" {
		return nil
	}
	decoded, err := hex.DecodeString(evidence.Digest)
	if err != nil || len(decoded) != 32 {
		return fmt.Errorf("Live object %s: local binding lacks evidence for %s constraint", input.Service().String(), input.DigestScheme)
	}
	var digest [32]byte
	copy(digest[:], decoded)
	return checkLiveDigest(input, digest, key)
}

func validateLiveEntry(metadata live.Metadata) error {
	if err := metadata.Validate(); err != nil {
		return err
	}
	entries := map[string]string{"E": "sandbox", "S": "snapshot", "image": "image", "overlay": "overlay", "memory": "memory"}
	if entries[metadata.Role] != metadata.Entry {
		return errors.New("Live role and tarstream entry disagree")
	}
	return nil
}

// ReceiveLive writes one layer through ordinary capture sinks. It does not
// publish a binding or switch a runtime reader; the single receiving owner does
// those after this function returns. No extra carrier, sync or reread is added.
func (s *ProcessStorage) ReceiveLive(ctx context.Context, directory, owner, mode string, metadata live.Metadata, source sparse.Source) (_ LiveReceived, _ fetch.Stream, retErr error) {
	var received LiveReceived
	if s == nil || source == nil || source.Size() != metadata.Size || !filepath.IsAbs(directory) {
		return received, nil, errors.New("Live receive requires storage, an owned absolute directory and matching source")
	}
	if err := validateLiveEntry(metadata); err != nil {
		return received, nil, err
	}
	ref, err := manifest.ParseRef(metadata.Ref)
	if err != nil || ref.Scheme != manifest.RefSchemeLive || ref.String() != ref.Service().String() {
		return received, nil, errors.New("Live receive requires a canonical service reference")
	}
	if mode != "local" && mode != "bundle" {
		return received, nil, errors.New("Live receive mode must be local or bundle")
	}
	if s.CustomerKeyFunc() == nil {
		return received, nil, errors.New("Live receive requires its fixed customer key")
	}
	key, err := s.CustomerKeyFunc()()
	if err != nil {
		return received, nil, err
	}
	defer clear(key[:])
	received = LiveReceived{Input: ref.String(), Metadata: metadata, KeyID: liveKeyID(key)}
	check := func(digest [32]byte) error {
		if err := checkLiveDigest(ref, digest, key); err != nil {
			return err
		}
		received.Digest = hex.EncodeToString(digest[:])
		return nil
	}
	view := &liveReceiveSource{ctx: live.Background(ctx), Source: source, payload: metadata.PayloadSize}
	var sink snapshot.ArtifactSink
	if mode == "local" {
		sink = snapshot.NewFileSink(directory, owner, s.LocalCodec(), s.LocalRequired(), nil).WithIdentityCheck(check)
	} else {
		cfg := s.ManifestConfig()
		if cfg == nil {
			return received, nil, errors.New("Live Bundle receive requires manifest configuration")
		}
		admission, err := cfg.WriteAdmission(ctx)
		if err != nil {
			return received, nil, err
		}
		bundle, err := snapshot.NewCheckpointBundleSink(directory, owner, cfg, s.CustomerKeyFunc(), admission, nil)
		if err != nil {
			return received, nil, err
		}
		if ref.DigestScheme != "" {
			view.digest, err = tarstream.NewLogicalDigest(ctx, metadata.Entry, view, metadata.PayloadSize)
			if err != nil {
				bundle.Close()
				return received, nil, err
			}
			bundle = bundle.WithBeforeCommit(func() error {
				digest, err := view.digest.Sum()
				if err != nil {
					return err
				}
				return check(digest)
			})
		}
		sink = bundle
	}
	defer func() { retErr = errors.Join(retErr, sink.Close()) }()
	var path string
	switch metadata.Role {
	case "E":
		received.LocalRef, path, err = sink.AbsorbSandbox(ctx, view)
	case "S":
		received.LocalRef, path, err = sink.AbsorbSnapshot(ctx, view)
	case "image":
		received.LocalRef, path, err = sink.AbsorbImageSource(ctx, view)
	case "memory":
		if file, ok := sink.(*snapshot.FileSink); ok {
			received.LocalRef, path, err = file.AbsorbMemorySource(ctx, view)
		} else {
			received.LocalRef, path, err = sink.AbsorbImageSource(ctx, view)
		}
	default:
		received.LocalRef, path, err = sink.AbsorbOverlaySource(ctx, view)
	}
	if err != nil {
		return received, nil, err
	}
	localRef, err := manifest.ParseRef(received.LocalRef)
	if err != nil {
		return received, nil, err
	}
	opened, err := s.OpenFileWithLocations(ctx, path, localRef, nil)
	if err != nil {
		return received, nil, err
	}
	if err = validateLiveLocalMetadata(ctx, metadata, opened); err != nil {
		return received, nil, errors.Join(err, opened.Close())
	}
	return received, opened, nil
}

func validateLiveLocalMetadata(ctx context.Context, metadata live.Metadata, source fetch.Stream) error {
	if source.Size() != metadata.Size {
		return errors.New("Live local logical size mismatch")
	}
	payload := source.Size()
	switch metadata.Role {
	case "E":
		root, err := sandboxfile.Open(ctx, borrowSource(source))
		if err != nil {
			return err
		}
		payload = root.ArchiveBase
		if root.Checkpoint != nil {
			root.Close()
			return errors.New("Live E cannot contain a private local checkpoint descriptor")
		}
		if err := root.Close(); err != nil {
			return err
		}
	case "S":
		root, err := snapshotfile.Open(ctx, borrowSource(source))
		if err != nil {
			return err
		}
		payload = root.ArchiveBase
		if root.LocalCheckpoint != nil {
			root.Close()
			return errors.New("Live S cannot contain a private local memory descriptor")
		}
		if err := root.Close(); err != nil {
			return err
		}
	case "image":
		image, err := sandboxfile.OpenImageEnvelope(ctx, borrowSource(source))
		if err != nil {
			return err
		}
		payload = image.Payload.Size()
		if err := image.FullStream.Close(); err != nil {
			return err
		}
	}
	if payload != metadata.PayloadSize {
		return errors.New("Live local payload/tail boundary mismatch")
	}
	return nil
}

// liveReceiveSource decorates only the receiver's normal monotone pass. Runs
// route back through ReadAt so neither ingest path can bypass observation.
type liveReceiveSource struct {
	ctx context.Context
	sparse.Source
	payload uint64
	digest  *tarstream.LogicalDigest
}

func (s *liveReceiveSource) PayloadCommitment() (uint64, [32]byte, bool) {
	return s.payload, [32]byte{}, false
}
func (*liveReceiveSource) TarStreamDigest(string) ([32]byte, bool) { return [32]byte{}, false }
func (s *liveReceiveSource) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	n, err := s.Source.ReadAt(live.Background(ctx), b, off)
	if err == nil && s.digest != nil {
		err = s.digest.Observe(off, b[:n])
	}
	return n, err
}
func (s *liveReceiveSource) RunAt(off, limit uint64) (sparse.Run, error) {
	run, err := carrier.RunAtContext(s.ctx, s.Source, off, limit)
	if err != nil {
		return nil, err
	}
	return liveReceiveRun{s, run}, nil
}

type liveReceiveRun struct {
	source *liveReceiveSource
	sparse.Run
}

func (r liveReceiveRun) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	if off > r.End()-r.Offset() || uint64(len(b)) > r.End()-r.Offset()-off {
		return 0, errors.New("Live receive read outside run")
	}
	if r.Kind() != sparse.Data {
		clear(b)
		return len(b), nil
	}
	return r.source.ReadAt(ctx, b, r.Offset()+off)
}
