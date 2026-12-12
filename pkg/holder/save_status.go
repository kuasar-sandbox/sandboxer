package holder

import (
	"context"
	"errors"
	"fmt"
)

// CheckSaveError observes the current owner's failure without disturbing its
// readable frozen source or requiring another write to the failing filesystem.
func CheckSaveError(ctx context.Context, store *Store, id string) error {
	r, err := store.Read(id)
	if err != nil {
		return err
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
		return fmt.Errorf("holder object %s save status: %w", id, errors.Join(err, readErr))
	}
	if failure != "" {
		return fmt.Errorf("holder object %s save: %s", id, failure)
	}
	return nil
}
func querySaveError(ctx context.Context, p Provider, id string) (string, error) {
	conn, err := dialProvider(ctx, p)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	if err = writeFrame(conn, message{Type: "save-status", Version: Version, ArtifactID: id}, nil); err != nil {
		return "", err
	}
	response, err := readHeader(conn)
	if err != nil {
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
