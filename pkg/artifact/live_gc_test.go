package artifact

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
)

func TestLiveCollectionUsesRecordedCarriersAndHonorsReaders(t *testing.T) {
	storage, owner, ref, _ := budgetLiveFixture(t, 0)
	directory := filepath.Dir(owner.directory)
	stream, _, err := owner.Open(t.Context(), ref, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := owner.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	stream.Close()
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	record, err := readLiveOwnerRecord(directory)
	if err != nil {
		t.Fatal(err)
	}
	var carrier string
	for _, entry := range record.Entries {
		r, _ := manifest.ParseRef(entry.Received.LocalRef)
		carrier = filepath.Join(directory, r.Path)
	}
	orphan := filepath.Join(owner.directory, "unrecorded.overlay")
	if err := os.WriteFile(orphan, []byte("unowned"), 0600); err != nil {
		t.Fatal(err)
	}
	reader, err := storage.OpenLiveCheckpoint(t.Context(), directory)
	if err != nil {
		t.Fatal(err)
	}
	held, _, err := reader.Open(t.Context(), ref, "")
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	gc := Checkpoint{SandboxID: "B", Directory: directory, Retain: []CheckpointSource{}}
	if err := storage.CleanupCheckpoint(t.Context(), gc); !errors.Is(err, ErrCheckpointMemoryReadersBusy) {
		t.Fatalf("reader fence: %v", err)
	}
	if _, err := os.Stat(carrier); err != nil {
		t.Fatal("reader's carrier removed", err)
	}
	held.Close()
	reader.Close()
	if err := storage.CleanupCheckpoint(t.Context(), gc); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(carrier); !os.IsNotExist(err) {
		t.Fatalf("unreachable carrier remains: %v", err)
	}
	if _, err := os.Stat(orphan); err != nil {
		t.Fatal("unrecorded file changed", err)
	}
	reader, err = storage.OpenLiveCheckpoint(t.Context(), directory)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if stream, _, err := reader.Open(t.Context(), ref, ""); err == nil {
		stream.Close()
		t.Fatal("released identity reopened")
	}
}
