package holder

import (
	"context"
	"fmt"
)

// CheckSaveError observes the current owner's failure without disturbing its
// readable frozen source or requiring another write to the failing filesystem.
func CheckSaveError(ctx context.Context, store *Store, id string) error {
	r, err := store.Read(id)
	if err != nil {
		return err
	}
	if r.Deleted || r.Deleting {
		return ErrDeleted
	}
	if r.Complete {
		return nil
	}
	if r.Error != "" {
		return fmt.Errorf("holder object %s save: %s", id, r.Error)
	}
	if r.Provider == nil || r.Provider.Peer == nil {
		return ErrUnavailable
	}
	failure, err := querySaveError(ctx, *r.Provider, id)
	if err != nil {
		// Completion can retire the provider between the read and the query.
		latest, readErr := store.Read(id)
		if readErr == nil && latest.Complete && !latest.Deleting && activatedOrigin(r.Origin, latest.Origin) {
			return nil
		}
		if readErr != nil {
			return fmt.Errorf("holder object %s save status: %w", id, readErr)
		}
		if latest.Deleted || latest.Deleting {
			return ErrDeleted
		}
		if !activatedOrigin(r.Origin, latest.Origin) || latest.Provider == nil || latest.Provider.Peer == nil || latest.Provider.Ref != r.Provider.Ref || *latest.Provider.Peer != *r.Provider.Peer {
			return ErrStale
		}
		if latest.Error != "" {
			return fmt.Errorf("holder object %s save: %s", id, latest.Error)
		}
		return fmt.Errorf("holder object %s save status: %w", id, err)
	}
	if failure != "" {
		return fmt.Errorf("holder object %s save: %s", id, failure)
	}
	return nil
}
func querySaveError(ctx context.Context, p Provider, id string) (string, error) {
	conn, err := dialProvider(ctx, p)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	if err = writeFrame(conn, message{Type: "save-status", Version: Version, ArtifactID: id}, nil); err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", err
	}
	response, err := readHeader(conn)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", err
	}
	if response.Type == "error" {
		return "", codeError(response.Code)
	}
	if response.Type != "save-state" {
		return "", ErrProtocol
	}
	return response.SaveError, nil
}
