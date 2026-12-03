package wal

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWALAppendAndReplay(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "node.wal")

	w, err := New(path)
	if err != nil {
		t.Fatalf("New() returned error: %v", err)
	}

	entries := []LogEntry{
		{Index: 1, Term: 1, Operation: OperationSet, Key: "alpha", Value: "one"},
		{Index: 2, Term: 1, Operation: OperationSet, Key: "beta", Value: "two"},
	}

	for _, entry := range entries {
		if err := w.Append(entry); err != nil {
			t.Fatalf("Append() returned error: %v", err)
		}
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close() returned error: %v", err)
	}

	replayed, err := ReadAll(path)
	if err != nil {
		t.Fatalf("ReadAll() returned error: %v", err)
	}

	if len(replayed) != len(entries) {
		t.Fatalf("expected %d entries, got %d", len(entries), len(replayed))
	}

	for i := range entries {
		if replayed[i].Index != entries[i].Index {
			t.Fatalf("entry %d index mismatch: got %d want %d", i, replayed[i].Index, entries[i].Index)
		}
		if replayed[i].Key != entries[i].Key {
			t.Fatalf("entry %d key mismatch: got %q want %q", i, replayed[i].Key, entries[i].Key)
		}
		if replayed[i].Value != entries[i].Value {
			t.Fatalf("entry %d value mismatch: got %q want %q", i, replayed[i].Value, entries[i].Value)
		}
	}

	if _, err := os.Stat(path); err != nil {
		t.Fatalf("expected WAL file to exist: %v", err)
	}
}
