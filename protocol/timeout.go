package protocol

import (
	"fmt"
	"net"
	"time"
)

const (
	headerTimeout        = 10 * time.Second
	responseWriteTimeout = 5 * time.Second
	responseReadTimeout  = 10 * time.Second

	// TransferIdleTimeout bounds each payload read or write.
	TransferIdleTimeout = 30 * time.Second
)

type idleConn struct {
	net.Conn
	timeout time.Duration
}

// WithIdleTimeout refreshes the deadline before each read or write.
// It allows an active transfer to run longer than the timeout.
func WithIdleTimeout(conn net.Conn, timeout time.Duration) net.Conn {
	return &idleConn{Conn: conn, timeout: timeout}
}

func (conn *idleConn) Read(p []byte) (int, error) {
	if err := conn.SetReadDeadline(time.Now().Add(conn.timeout)); err != nil {
		return 0, fmt.Errorf("set payload read deadline: %w", err)
	}
	return conn.Conn.Read(p)
}

func (conn *idleConn) Write(p []byte) (int, error) {
	if err := conn.SetWriteDeadline(time.Now().Add(conn.timeout)); err != nil {
		return 0, fmt.Errorf("set payload write deadline: %w", err)
	}
	return conn.Conn.Write(p)
}
