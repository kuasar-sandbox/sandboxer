package artifact

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/kuasar-sandbox/sandboxer/internal/writebudget"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/live"
)

// HolderLiveTasks fixes one upstream and its complete manifest before any
// protocol bytes are consumed. The returned SourceSet must remain owned by
// the foreground holder until Runtime.Run has joined every task's real I/O.
func (s *ProcessStorage) HolderLiveTasks(ctx context.Context, directory, owner, mode string, input live.Input, refs []string, files map[int]*os.File) ([]holder.Task, *live.SourceSet, error) {
	if s == nil || s.CustomerKeyFunc() == nil || len(refs) == 0 || mode != "local" && mode != "bundle" {
		return nil, nil, holder.ErrProtocol
	}
	key, err := s.CustomerKeyFunc()()
	if err != nil {
		return nil, nil, err
	}
	defer clear(key[:])
	store, err := holder.NewStore(directory)
	if err != nil {
		return nil, nil, err
	}
	canonical := map[string]manifest.Ref{}
	for _, raw := range refs {
		ref, err := manifest.ParseRef(raw)
		if err != nil || ref.Scheme != manifest.RefSchemeLive || ref.Source != input.Source {
			return nil, nil, holder.ErrProtocol
		}
		service := ref.Service()
		if old, ok := canonical[service.Path]; ok && old.String() != service.String() {
			return nil, nil, holder.ErrConflict
		}
		canonical[service.Path] = service
	}
	endpointIdentity := input.Endpoint.String()
	if input.Endpoint.Network == "fd" {
		endpointIdentity = "fd"
	}
	binding, err := store.Binding(input.Source, endpointIdentity, liveKeyID(key), true)
	if err != nil {
		return nil, nil, err
	}
	var tasks []holder.Task
	var pending bool
	for _, ref := range canonical {
		id := liveObjectKey(binding.ID, ref)
		r, err := store.Read(id)
		origin := holder.Origin{Kind: "live", Ref: ref.String(), Binding: binding.ID, Scope: binding.Scope, Endpoint: endpointIdentity}
		if errors.Is(err, os.ErrNotExist) {
			r = holder.Record{Version: holder.Version, ID: id, Owner: owner, Origin: origin}
		} else if err != nil {
			return nil, nil, err
		} else {
			if binding.Scope == "" && r.Origin.Scope != "" {
				binding, err = store.Binding(input.Source, endpointIdentity, liveKeyID(key), false)
				if err != nil {
					return nil, nil, err
				}
			}
			if r.Origin.Kind != "live" || r.Origin.Binding != binding.ID || r.Origin.Ref != ref.String() || r.Origin.Scope != binding.Scope && (r.Origin.Scope != "" || r.Metadata != nil) {
				return nil, nil, holder.ErrConflict
			}
			if r.Deleting && !r.Deleted {
				return nil, nil, holder.ErrDeleting
			}
			if r.Deleted {
				// A sibling may have authenticated the binding after this object
				// was deleted. Preserve its original identity until Prepare checks
				// ExpectScope and BindScope records the authenticated scope.
				origin.Scope = r.Origin.Scope
				// Only Runtime.Claim may authorize explicit recreation, under
				// all writer locks and the metadata gate.
				r = holder.Record{Version: holder.Version, ID: id, Owner: owner, Origin: origin}
			} else {
				r.Owner = owner
				if !r.Complete {
					r.Provider = nil
				}
			}
		}
		pending = pending || !r.Complete
		tasks = append(tasks, holder.Task{Record: r, Local: s.HolderLocal(directory), Cleanup: store.CleanupOwned, Permanent: func(err error) bool {
			return holderLivePermanent(err) || input.Endpoint.Network == "fd" && errors.Is(err, live.ErrNewConnection)
		}})
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].Record.ID < tasks[j].Record.ID })
	var sources *live.SourceSet
	var group *live.Group
	if pending {
		// Acquiring FD ownership validates/duplicates descriptors only; the
		// first network handshake occurs in Prepare, after Runtime has all
		// nonblocking writer claims. There is exactly one group for this batch.
		sources, err = live.NewSourceSet(ctx, key, []live.Input{input}, files)
		if err != nil {
			return nil, nil, err
		}
		pin, err := store.PinLiveSource(binding.ID)
		if err != nil {
			sources.Close()
			return nil, nil, err
		}
		sources.HoldUntilClosed(pin)
		group, err = sources.Group(input.Source)
		if err != nil {
			sources.Close()
			return nil, nil, err
		}
		if binding.Scope != "" {
			decoded, err := hex.DecodeString(binding.Scope)
			if err != nil || len(decoded) != 32 {
				sources.Close()
				return nil, nil, holder.ErrProtocol
			}
			var scope [32]byte
			copy(scope[:], decoded)
			if err = group.ExpectScope(scope); err != nil {
				sources.Close()
				return nil, nil, err
			}
		}
	}
	budget := &liveDiskBudget{directory: directory}
	for i := range tasks {
		record := tasks[i].Record
		tasks[i].Prepare = func(ctx context.Context) (fetch.Stream, holder.Metadata, error) {
			if group == nil {
				return nil, holder.Metadata{}, holder.ErrUnavailable
			}
			source, err := group.Open(ctx, record.Origin.Ref, true)
			if err != nil {
				return nil, holder.Metadata{}, err
			}
			scope, ok := group.Scope()
			if !ok {
				source.Close()
				return nil, holder.Metadata{}, holder.ErrConflict
			}
			encoded := hex.EncodeToString(scope[:])
			if err = store.BindSourceScope(binding.ID, encoded); err == nil {
				err = store.BindScope(record.ID, owner, encoded)
			}
			if err != nil {
				source.Close()
				return nil, holder.Metadata{}, err
			}
			m := source.Metadata()
			return source, holder.Metadata{Role: m.Role, Entry: m.Entry, Size: m.Size, PayloadSize: m.PayloadSize}, nil
		}
		tasks[i].Demand = func(ctx context.Context) error {
			if group == nil {
				return holder.ErrUnavailable
			}
			return group.Demand(ctx, record.Origin.Ref)
		}
		tasks[i].Save = func(ctx context.Context, source sparse.Source, r holder.Record) (holder.Completion, fetch.Stream, error) {
			if input.Endpoint.Network == "fd" {
				if _, err := group.Session(ctx); err != nil {
					return holder.Completion{}, nil, err
				}
			}
			workspace, err := store.Workspace(r.ID, owner)
			if err != nil {
				return holder.Completion{}, nil, err
			}
			if r.Metadata == nil {
				return holder.Completion{}, nil, holder.ErrProtocol
			}
			m := r.Metadata
			reservation, err := budget.beginReceiveDisk()
			if err != nil {
				return holder.Completion{}, nil, err
			}
			defer reservation.release()
			ctx = writebudget.WithReservation(ctx, func(n int) (func(int), error) { return reservation.reserve(ctx, n) })
			received, local, err := s.ReceiveLive(live.Background(ctx), workspace, owner, mode, live.Metadata{Ref: r.Origin.Ref, Role: m.Role, Entry: m.Entry, Size: m.Size, PayloadSize: m.PayloadSize}, source)
			if err != nil {
				return holder.Completion{}, nil, err
			}
			ref, err := manifest.ParseRef(received.LocalRef)
			if err != nil {
				local.Close()
				return holder.Completion{}, nil, err
			}
			path := filepath.Join(workspace, ref.Path)
			received.LocalRef, err = holderLocalReference(directory, path, received.LocalRef)
			if err != nil {
				local.Close()
				return holder.Completion{}, nil, err
			}
			evidence, err := json.Marshal(received)
			if err != nil {
				local.Close()
				return holder.Completion{}, nil, err
			}
			return holder.Completion{Ref: received.LocalRef, Evidence: evidence}, local, nil
		}
	}
	return tasks, sources, nil
}

func holderLivePermanent(err error) bool {
	var artifactError *live.ArtifactError
	return errors.Is(err, live.ErrAuthentication) || errors.Is(err, live.ErrScopeChanged) || errors.Is(err, live.ErrProtocol) || errors.As(err, &artifactError) && artifactError.Code != "BUSY" && artifactError.Code != "UNAVAILABLE" || strings.Contains(err.Error(), "INTEGRITY")
}

// HolderLocal opens the exact committed artifact through normal storage. It
// never starts an upstream or reconstructs missing completion evidence.
func (s *ProcessStorage) HolderLocal(directory string) holder.LocalOpener {
	return func(ctx context.Context, r holder.Record) (fetch.Stream, error) {
		if r.Metadata == nil {
			return nil, holder.ErrProtocol
		}
		if r.Origin.Kind == "live" {
			if s.CustomerKeyFunc() == nil {
				return nil, holder.ErrConflict
			}
			key, err := s.CustomerKeyFunc()()
			if err != nil {
				return nil, err
			}
			defer clear(key[:])
			var evidence LiveReceived
			if err = json.Unmarshal(r.Evidence, &evidence); err != nil {
				return nil, err
			}
			input, err := manifest.ParseRef(r.Origin.Ref)
			if err != nil {
				return nil, err
			}
			if err = VerifyLiveReuse(evidence, input, key); err != nil {
				return nil, err
			}
			m := evidence.Metadata
			if evidence.LocalRef != r.LocalRef || m.Role != r.Metadata.Role || m.Entry != r.Metadata.Entry || m.Size != r.Metadata.Size || m.PayloadSize != r.Metadata.PayloadSize {
				return nil, holder.ErrConflict
			}
		}
		ref, err := manifest.ParseRef(r.LocalRef)
		if err != nil || ref.Scheme != manifest.RefSchemeFile || ref.Digest == "" {
			return nil, holder.ErrProtocol
		}
		path, err := manifest.RefLocations(nil).ResolveFile(ref, directory)
		if err != nil {
			return nil, err
		}
		local, err := s.OpenFileWithLocations(ctx, path, ref, nil)
		if err != nil {
			return nil, err
		}
		if local.Size() != r.Metadata.Size {
			local.Close()
			return nil, holder.ErrConflict
		}
		if r.Origin.Kind == "live" {
			m := r.Metadata
			if err = validateLiveLocalMetadata(ctx, live.Metadata{Ref: r.Origin.Ref, Role: m.Role, Entry: m.Entry, Size: m.Size, PayloadSize: m.PayloadSize}, local); err != nil {
				local.Close()
				return nil, err
			}
		}
		return local, nil
	}
}
