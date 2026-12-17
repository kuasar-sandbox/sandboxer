package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestHolderReceiveModeRejectedBeforeHandoff(t *testing.T) {
	for name, args := range map[string][]string{
		"conflicting-live": {"--live-from", "fd:%d", "--live-ref", "ref", "--mode", "bundle", "--checkpoint-mode", "local"},
		"empty-live":       {"--live-from", "fd:%d", "--live-ref", "ref", "--mode="},
		"invalid-legacy":   {"--checkpoint-ref", "missing", "--checkpoint-mode", "invalid"},
		"legacy-memory":    {"--mem-from", "%d", "--mem-ref", "missing", "--mode", "local"},
		"mixed-memory":     {"--mem-from", "%d", "--mem-ref", "missing", "--mode", "bundle", "--checkpoint-mode", "bundle"},
		"group":            {"--checkpoint-ref", "missing", "--mode", "local"},
		"mixed-group":      {"--checkpoint-ref", "missing", "--mode", "bundle", "--checkpoint-mode", "bundle", "--live-from", "fd:%d", "--live-ref", "ref"},
	} {
		t.Run(name, func(t *testing.T) {
			r, w, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			defer w.Close()
			for i, arg := range args {
				if arg == "%d" || arg == "fd:%d" {
					args[i] = fmt.Sprintf(arg, r.Fd())
				}
			}
			dir := filepath.Join(t.TempDir(), "uncreated")
			if code := holderCmd(append([]string{"--checkpoint-dir", dir}, args...)); code != 2 {
				t.Fatalf("usage error expected before any storage access, got %d", code)
			}
			if _, err := r.Stat(); err != nil {
				t.Fatalf("source FD adopted: %v", err)
			}
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				t.Fatalf("checkpoint directory touched: %v", err)
			}
		})
	}
}
