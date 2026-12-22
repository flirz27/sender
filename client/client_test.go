package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"sender/protocol"
)

func respondToTestUpload(conn net.Conn, payload string, success bool, message string, disconnect bool) error {
	name, size, err := protocol.ReadHeader(conn)
	if err != nil {
		return err
	}
	if name != "report.txt" || size != uint64(len(payload)) {
		return fmt.Errorf("unexpected header: name = %q, size = %d", name, size)
	}

	body := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, body); err != nil {
		return err
	}
	if string(body) != payload {
		return fmt.Errorf("uploaded payload does not match")
	}
	if disconnect {
		return nil
	}
	return protocol.SendResponse(conn, success, message)
}

func TestSendFileServerResponse(t *testing.T) {
	const payload = "test payload"

	tests := []struct {
		name       string
		success    bool
		message    string
		disconnect bool
		wantError  string
	}{
		{name: "accepted", success: true, message: "Saved as report.txt"},
		{name: "rejected", message: "Could not save file", wantError: "server rejected upload: Could not save file"},
		{name: "connection lost", disconnect: true, wantError: "read server response"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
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

			serverResult := make(chan error, 1)
			go func() {
				err := respondToTestUpload(server, payload, tt.success, tt.message, tt.disconnect)
				serverResult <- errors.Join(err, server.Close())
			}()

			message, err := sendFile(client, strings.NewReader(payload), "report.txt", uint64(len(payload)))
			if serverErr := <-serverResult; serverErr != nil {
				t.Fatalf("test server: %v", serverErr)
			}

			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) {
					t.Errorf("error = %v, want %q", err, tt.wantError)
				}
				return
			}
			if err != nil {
				t.Fatalf("send file: %v", err)
			}
			if message != tt.message {
				t.Errorf("message = %q, want %q", message, tt.message)
			}
		})
	}
}

func TestSendFileHeaderError(t *testing.T) {
	client, server := net.Pipe()
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("close client pipe: %v", err)
		}
	})
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := sendFile(client, strings.NewReader(""), "report.txt", 0); !errors.Is(err, io.ErrClosedPipe) {
		t.Errorf("error = %v, want closed pipe", err)
	}
}

func TestRunInvalidInput(t *testing.T) {
	if err := run(nil); err == nil {
		t.Error("missing arguments should return an error")
	}

	path := filepath.Join(t.TempDir(), "missing.txt")
	if err := run([]string{path, "127.0.0.1", "9000"}); err == nil {
		t.Error("a missing file should return an error")
	}
}
