package main

import (
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"sender/protocol"
)

func startTestHandler(t *testing.T) (net.Conn, <-chan error) {
	t.Helper()

	client, server := net.Pipe()
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("close client pipe: %v", err)
		}
		if err := server.Close(); err != nil {
			t.Errorf("close server pipe: %v", err)
		}
	})

	deadline := time.Now().Add(5 * time.Second)
	if err := client.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := server.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}

	result := make(chan error, 1)
	go func() {
		result <- handleClient(server)
	}()

	return client, result
}

func TestHandleClientSuccess(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.Mkdir("uploads", 0755); err != nil {
		t.Fatal(err)
	}

	client, result := startTestHandler(t)
	const payload = "test payload"

	if err := protocol.SendHeader(client, "report.txt", uint64(len(payload))); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(client, payload); err != nil {
		t.Fatal(err)
	}

	success, message, err := protocol.ReadResponse(client)
	if err != nil || !success {
		t.Fatalf("read success response: success = %v, message = %q, error = %v", success, message, err)
	}
	if err := <-result; err != nil {
		t.Fatalf("handler error: %v", err)
	}

	name, ok := strings.CutPrefix(message, "Saved as ")
	if !ok {
		t.Fatalf("unexpected success message: %q", message)
	}
	assertFileContent(t, filepath.Join("uploads", name), payload)
}

func TestHandleClientResponseError(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.Mkdir("uploads", 0755); err != nil {
		t.Fatal(err)
	}

	client, result := startTestHandler(t)
	const payload = "test payload"

	if err := protocol.SendHeader(client, "report.txt", uint64(len(payload))); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(client, payload); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}

	if err := <-result; err == nil || !strings.Contains(err.Error(), "send confirmation") {
		t.Errorf("error = %v, want confirmation error", err)
	}

	entries, err := os.ReadDir("uploads")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("saved file count = %d, want 1", len(entries))
	}
	assertFileContent(t, filepath.Join("uploads", entries[0].Name()), payload)
}

func TestHandleClientSaveError(t *testing.T) {
	t.Chdir(t.TempDir())

	client, result := startTestHandler(t)
	if err := protocol.SendHeader(client, "report.txt", 0); err != nil {
		t.Fatal(err)
	}

	success, message, err := protocol.ReadResponse(client)
	if err != nil {
		t.Fatalf("read error response: %v", err)
	}
	if success || message != "Could not save file" {
		t.Errorf("unexpected response: success = %v, message = %q", success, message)
	}
	if err := <-result; err == nil || !strings.Contains(err.Error(), "save file") {
		t.Errorf("handler error = %v, want save error", err)
	}
}
