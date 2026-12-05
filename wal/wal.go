package wal

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	OperationSet = "set"
	OperationDel = "del"
)

type LogEntry struct {
	Index     uint64 `json:"index"`
	Term      uint64 `json:"term"`
	Operation string `json:"operation"`
	Key       string `json:"key"`
	Value     string `json:"value"`
}

type WAL struct {
	file *os.File
	w    *bufio.Writer
	path string
}

func New(path string) (*WAL, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create WAL dir: %w", err)
	}

	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open WAL: %w", err)
	}

	return &WAL{file: f, w: bufio.NewWriter(f), path: path}, nil
}

func (w *WAL) Append(entry LogEntry) error {
	data, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("marshal entry: %w", err)
	}

	if _, err := w.w.Write(append(data, '\n')); err != nil {
		return fmt.Errorf("write entry: %w", err)
	}

	if err := w.w.Flush(); err != nil {
		return fmt.Errorf("flush entry: %w", err)
	}

	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("sync entry: %w", err)
	}

	return nil
}

func (w *WAL) Close() error {
	if w == nil || w.file == nil {
		return nil
	}
	if err := w.w.Flush(); err != nil {
		return err
	}
	return w.file.Close()
}

func ReadAll(path string) ([]LogEntry, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("open WAL: %w", err)
	}
	defer f.Close()

	var entries []LogEntry
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		var entry LogEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			return nil, fmt.Errorf("unmarshal WAL line: %w", err)
		}
		entries = append(entries, entry)
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan WAL: %w", err)
	}

	return entries, nil
}
