package holder

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

func TestVersionDeletionDefersOnlyVerifiedSaverOfSameDiff(t *testing.T) {
	for _, mode := range []string{"matching", "different-diff", "no-claim"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			records, err := NewStore(dir)
			if err != nil {
				t.Fatal(err)
			}
			owner, _ := resource.NewClientID()
			process, _ := resource.IdentifyProcess(os.Getpid())
			output := VersionOutput{Path: filepath.Join("memory", "diffs", "shared.diff"), DiffID: "shared", CheckpointID: "C1"}
			if err := os.MkdirAll(filepath.Join(dir, "memory", "diffs"), 0700); err != nil {
				t.Fatal(err)
			}
			writer, err := diffstore.Create(filepath.Join(dir, output.Path), diffstore.Options{DiffID: "shared", LogicalSize: 4096})
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close()
			if err = writer.Checkpoint(ctx, "C1"); err != nil {
				t.Fatal(err)
			}
			old := Record{Version: Version, ID: "old", Owner: owner, Origin: Origin{Kind: "memfd", Ref: "old"}, Metadata: &Metadata{Role: "memory", Entry: "memory", Size: 4096, PayloadSize: 4096}, Versions: []VersionOutput{output}}
			if err = records.Create(old); err != nil {
				t.Fatal(err)
			}
			next := old
			next.ID = "next"
			next.Origin.Ref = "next"
			next.Versions = []VersionOutput{{Path: output.Path, DiffID: output.DiffID, CheckpointID: "C2"}}
			if mode == "different-diff" {
				next.Versions[0] = VersionOutput{Path: "memory/diffs/other.diff", DiffID: "other", CheckpointID: "C2"}
			}
			if err = records.Create(next); err != nil {
				t.Fatal(err)
			}
			var claim *Claim
			if mode != "no-claim" {
				claim, err = records.Claim([]Record{next}, false)
				if err != nil {
					t.Fatal(err)
				}
				defer claim.Close()
			}
			if err = records.Update(next.ID, owner, func(r *Record) error {
				r.Provider = &Provider{Ref: "@kuasar.holder." + owner, Peer: &process}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err = records.MarkDeleting(old.ID, false); err != nil {
				t.Fatal(err)
			}
			err = records.ExecuteDeletion(ctx, old.ID)
			if !errors.Is(err, diffstore.ErrBusy) || errors.Is(err, ErrVersionBusy) != (mode == "matching") {
				t.Fatalf("busy classification: %v", err)
			}
			if r, _ := records.Read(old.ID); r.Deleted || len(r.Versions) == 0 {
				t.Fatal("deferred deletion lost durable retry intent")
			}
			if err = writer.Close(); err != nil {
				t.Fatal(err)
			}
			if claim != nil {
				claim.Close()
			}
			if err = records.ExecuteDeletion(ctx, old.ID); err != nil {
				t.Fatal(err)
			}
			if r, _ := records.Read(old.ID); !r.Deleted {
				t.Fatal("retry did not complete")
			}
		})
	}
}
