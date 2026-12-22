package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"sender/protocol"
)

func TestSaveUploadPreservesExistingFile(t *testing.T) {
	directory := t.TempDir()
	original := filepath.Join(directory, "report.txt")
	if err := os.WriteFile(original, []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}

	var count uint64
	name, err := saveUpload(strings.NewReader("new content"), directory, "report.txt", 11, &count)
	if err != nil {
		t.Fatal(err)
	}
	if name == "report.txt" || !strings.HasPrefix(name, "report-") || !strings.HasSuffix(name, ".txt") {
		t.Fatalf("unexpected saved name: %q", name)
	}
	assertFileContent(t, original, "existing")
	assertFileContent(t, filepath.Join(directory, name), "new content")
	if count != 11 {
		t.Fatalf("count = %d, want 11", count)
	}
}

func TestSaveUploadConcurrentSameFilename(t *testing.T) {
	directory := t.TempDir()
	const uploads = 16
	type result struct {
		name, payload string
		count         uint64
		err           error
	}
	results := make(chan result, uploads)
	start := make(chan struct{})
	for i := 0; i < uploads; i++ {
		go func(index int) {
			<-start
			payload := strings.Repeat(fmt.Sprintf("payload-%d;", index), 256)
			var count uint64
			name, err := saveUpload(strings.NewReader(payload), directory, "report.txt", uint64(len(payload)), &count)
			results <- result{name: name, payload: payload, count: count, err: err}
		}(i)
	}
	close(start)

	names := make(map[string]bool)
	for i := 0; i < uploads; i++ {
		result := <-results
		if result.err != nil {
			t.Errorf("save upload: %v", result.err)
			continue
		}
		if names[result.name] {
			t.Errorf("duplicate destination: %q", result.name)
		}
		names[result.name] = true
		assertFileContent(t, filepath.Join(directory, result.name), result.payload)
		if result.count != uint64(len(result.payload)) {
			t.Errorf("count = %d, want %d", result.count, len(result.payload))
		}
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != uploads {
		t.Fatalf("directory contains %d files, want %d", len(entries), uploads)
	}
}

func TestSaveUploadRemovesIncompleteFile(t *testing.T) {
	directory := t.TempDir()
	var count uint64
	name, err := saveUpload(strings.NewReader("abc"), directory, "report.txt", 10, &count)
	if err == nil {
		t.Fatal("expected an error for an incomplete upload")
	}
	if name != "" {
		t.Errorf("returned a final name for a failed upload: %q", name)
	}
	if count != 3 {
		t.Errorf("count = %d, want 3", count)
	}
	assertDirectoryEmpty(t, directory)
}

func TestSaveUploadRemovesTimedOutFile(t *testing.T) {
	directory := t.TempDir()
	client, server := net.Pipe()
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("close client pipe: %v", err)
		}
		if err := server.Close(); err != nil {
			t.Errorf("close server pipe: %v", err)
		}
	})
	if err := client.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}

	var count uint64
	result := make(chan error, 1)
	go func() {
		reader := protocol.WithIdleTimeout(server, 100*time.Millisecond)
		_, err := saveUpload(reader, directory, "report.txt", 10, &count)
		result <- err
	}()

	if _, err := io.WriteString(client, "abc"); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("upload error = %v, want deadline exceeded", err)
	}
	if count != 3 {
		t.Errorf("count = %d, want 3", count)
	}
	assertDirectoryEmpty(t, directory)
}

func TestSaveUploadEmptyFile(t *testing.T) {
	directory := t.TempDir()
	var count uint64
	name, err := saveUpload(strings.NewReader(""), directory, "empty.bin", 0, &count)
	if err != nil {
		t.Fatal(err)
	}
	assertFileContent(t, filepath.Join(directory, name), "")
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("directory contains %d files, want 1", len(entries))
	}
}

func TestSaveUploadPublishesOnlyAfterReceivingPayload(t *testing.T) {
	directory := t.TempDir()
	reader, writer := io.Pipe()
	t.Cleanup(func() {
		if err := reader.Close(); err != nil {
			t.Errorf("close pipe reader: %v", err)
		}
		if err := writer.Close(); err != nil {
			t.Errorf("close pipe writer: %v", err)
		}
	})
	type result struct {
		name string
		err  error
	}
	done := make(chan result, 1)
	go func() {
		var count uint64
		name, err := saveUpload(reader, directory, "report.txt", 6, &count)
		done <- result{name, err}
	}()

	if _, err := io.WriteString(writer, "abc"); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || !strings.HasSuffix(entries[0].Name(), ".part") {
		t.Fatalf("expected only a temporary file during the upload, got %v", entries)
	}
	if _, err := io.WriteString(writer, "def"); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close pipe writer: %v", err)
	}
	outcome := <-done
	if outcome.err != nil {
		t.Fatal(outcome.err)
	}
	assertFileContent(t, filepath.Join(directory, outcome.name), "abcdef")
	entries, err = os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != outcome.name {
		t.Fatalf("unexpected files after upload: %v", entries)
	}
}

func TestSaveUploadCleansUpWhenDestinationCannotBeCreated(t *testing.T) {
	directory := t.TempDir()
	var count uint64
	_, err := saveUpload(strings.NewReader("abc"), directory, "bad\x00.txt", 3, &count)
	if err == nil {
		t.Fatal("expected an error for a filename containing a NUL byte")
	}
	assertDirectoryEmpty(t, directory)
}

func TestSaveUploadRejectsUnsupportedSize(t *testing.T) {
	directory := t.TempDir()
	var count uint64
	_, err := saveUpload(strings.NewReader(""), directory, "report.txt", 1<<63, &count)
	if err == nil {
		t.Fatal("expected an error for a size exceeding int64")
	}
	assertDirectoryEmpty(t, directory)
}

func assertFileContent(t *testing.T, path, want string) {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(content) != want {
		t.Errorf("content of %s does not match the uploaded payload", path)
	}
}

func assertDirectoryEmpty(t *testing.T, directory string) {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("files remain after a failed upload: %v", entries)
	}
}
