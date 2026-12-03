package diffstore

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestEndedViewRejectsWrongKeyMissingWriterAndCapacityWithoutMutation(t *testing.T) {
	ctx := context.Background()
	key, wrong := [32]byte{1}, [32]byte{2}
	for _, versioned := range []bool{false, true} {
		name := "ordinary"
		if versioned {
			name = "versioned"
		}
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "disk.diff")
			expected := Options{DiffID: "disk", BaseID: "base", LogicalSize: 8192, Key: &key, RequireEncryption: true}
			payload := bytes.Repeat([]byte{31}, 4096)
			if versioned {
				disk, err := Create(path, expected)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := disk.WriteAt(payload, 0); err != nil {
					t.Fatal(err)
				}
				if err := disk.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				disk, err := OpenDisk(path, nil, DiffInit{CreateSize: 8192}, WithDiffEncryption(key, true))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := disk.WriteAt(payload, 0); err != nil {
					t.Fatal(err)
				}
				if err := disk.Close(); err != nil {
					t.Fatal(err)
				}
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			for _, scenario := range []string{"wrong-key", "missing-key", "wrong-capacity", "missing-writer"} {
				t.Run(scenario, func(t *testing.T) {
					options, input := expected, path
					switch scenario {
					case "wrong-key":
						options.Key = &wrong
					case "missing-key":
						options.Key = nil
					case "wrong-capacity":
						options.LogicalSize *= 2
					case "missing-writer":
						input += ".missing"
					}
					view, err := OpenEndedView(ctx, input, versioned, options)
					if err == nil {
						view.Close()
						t.Fatal("invalid ended input accepted")
					}
					after, err := os.ReadFile(path)
					if err != nil || !bytes.Equal(before, after) {
						t.Fatalf("failed open changed source: %v", err)
					}
					if input != path {
						if _, err := os.Stat(input); !os.IsNotExist(err) {
							t.Fatal("missing ended writer was created")
						}
					}
				})
			}
			view, err := OpenEndedView(ctx, path, versioned, expected)
			if err != nil {
				t.Fatal(err)
			}
			defer view.Close()
			got := make([]byte, len(payload))
			if _, err := view.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("correct key could not read last state: %v", err)
			}
		})
	}
}
