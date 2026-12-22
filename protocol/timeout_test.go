package protocol

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"testing"
	"time"
)

func testPipe(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()

	conn, peer := net.Pipe()
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close connection: %v", err)
		}
		if err := peer.Close(); err != nil {
			t.Errorf("close peer: %v", err)
		}
	})
	deadline := time.Now().Add(3 * time.Second)
	if err := conn.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := peer.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	return conn, peer
}

type deadlineRecorder struct {
	net.Conn
	readCalls  int
	writeCalls int
	shorten    time.Duration
}

func (conn *deadlineRecorder) SetReadDeadline(deadline time.Time) error {
	conn.readCalls++
	if conn.shorten > 0 {
		deadline = time.Now().Add(conn.shorten)
	}
	return conn.Conn.SetReadDeadline(deadline)
}

func (conn *deadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	conn.writeCalls++
	if conn.shorten > 0 {
		deadline = time.Now().Add(conn.shorten)
	}
	return conn.Conn.SetWriteDeadline(deadline)
}

func TestHeaderTimeout(t *testing.T) {
	t.Run("read", func(t *testing.T) {
		conn, _ := testPipe(t)
		recorded := &deadlineRecorder{Conn: conn, shorten: 25 * time.Millisecond}

		if _, _, err := ReadHeader(recorded); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Errorf("read header error = %v, want deadline exceeded", err)
		}
		if recorded.readCalls != 1 {
			t.Errorf("read deadline calls = %d, want 1", recorded.readCalls)
		}
	})

	t.Run("write", func(t *testing.T) {
		conn, _ := testPipe(t)
		recorded := &deadlineRecorder{Conn: conn, shorten: 25 * time.Millisecond}

		if err := SendHeader(recorded, "report.txt", 10); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Errorf("write header error = %v, want deadline exceeded", err)
		}
		if recorded.writeCalls != 1 {
			t.Errorf("write deadline calls = %d, want 1", recorded.writeCalls)
		}
	})
}

func TestIdleTimeout(t *testing.T) {
	t.Run("read", func(t *testing.T) {
		conn, _ := testPipe(t)
		conn = WithIdleTimeout(conn, 25*time.Millisecond)

		if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Errorf("read error = %v, want deadline exceeded", err)
		}
	})

	t.Run("write", func(t *testing.T) {
		conn, _ := testPipe(t)
		conn = WithIdleTimeout(conn, 25*time.Millisecond)

		if _, err := conn.Write([]byte("x")); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Errorf("write error = %v, want deadline exceeded", err)
		}
	})
}

func TestIdleTimeoutRefreshesDeadlines(t *testing.T) {
	conn, peer := testPipe(t)
	recorded := &deadlineRecorder{Conn: conn}
	conn = WithIdleTimeout(recorded, time.Second)

	peerResult := make(chan error, 1)
	go func() {
		if _, err := io.WriteString(peer, "ab"); err != nil {
			peerResult <- err
			return
		}
		var payload [2]byte
		_, err := io.ReadFull(peer, payload[:])
		if err == nil && string(payload[:]) != "xy" {
			err = fmt.Errorf("unexpected payload: %q", payload[:])
		}
		peerResult <- err
	}()

	for _, want := range []byte{'a', 'b'} {
		var got [1]byte
		if _, err := io.ReadFull(conn, got[:]); err != nil {
			t.Fatal(err)
		}
		if got[0] != want {
			t.Errorf("read byte = %q, want %q", got[0], want)
		}
	}
	for _, value := range []byte{'x', 'y'} {
		if _, err := conn.Write([]byte{value}); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-peerResult; err != nil {
		t.Fatal(err)
	}

	if recorded.readCalls != 2 || recorded.writeCalls != 2 {
		t.Errorf("deadline calls: read = %d, write = %d, want 2 each", recorded.readCalls, recorded.writeCalls)
	}
}
