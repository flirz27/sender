package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
	"time"

	"sender/protocol"
)

type CountingWriter struct {
	writer io.Writer
	count  *uint64
}

func (cw *CountingWriter) Write(p []byte) (int, error) {
	n, err := cw.writer.Write(p)
	if n > 0 {
		atomic.AddUint64(cw.count, uint64(n))
	}

	return n, err
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: server <port>")
	}

	port := args[0]
	if err := os.MkdirAll("uploads", 0755); err != nil {
		return fmt.Errorf("create uploads directory: %w", err)
	}

	listener, err := net.Listen("tcp", ":"+port)
	if err != nil {
		return fmt.Errorf("listen on port %s: %w", port, err)
	}
	defer func() {
		if err := listener.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "close listener: %v\n", err)
		}
	}()

	fmt.Printf("Server running on port %s\n", port)

	for {
		conn, err := listener.Accept()
		if err != nil {
			return fmt.Errorf("accept connection: %w", err)
		}

		go func(conn net.Conn) {
			clientAddr := conn.RemoteAddr().String()
			if err := handleClient(conn); err != nil {
				fmt.Fprintf(os.Stderr, "[%s] %v\n", clientAddr, err)
			}
		}(conn)
	}
}

func handleClient(conn net.Conn) error {
	clientAddr := conn.RemoteAddr().String()
	defer func() {
		if err := conn.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "[%s] close connection: %v\n", clientAddr, err)
		}
	}()

	fmt.Printf("[%s] Connection established\n", clientAddr)

	filename, filesize, err := protocol.ReadHeader(conn)
	if err != nil {
		return fmt.Errorf("read header: %w", err)
	}

	var totalBytes uint64
	startTime := time.Now()
	lastReportTime := startTime
	var lastReportBytes uint64 = 0
	reportCount := 0

	stopMonitor := make(chan struct{})
	monitorDone := make(chan struct{})
	go func() {
		defer close(monitorDone)
		ticker := time.NewTicker(3 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				now := time.Now()
				currentBytes := atomic.LoadUint64(&totalBytes)
				dt := now.Sub(lastReportTime).Seconds()

				instSpeed := float64(currentBytes-lastReportBytes) / dt
				avgSpeed := float64(currentBytes) / now.Sub(startTime).Seconds()

				fmt.Printf("[%s] instantaneous: %.2f B/sec | Average: %.2f B/sec\n", clientAddr, instSpeed, avgSpeed)

				lastReportTime = now
				lastReportBytes = currentBytes
				reportCount++
			case <-stopMonitor:
				if reportCount == 0 {
					now := time.Now()
					currentBytes := atomic.LoadUint64(&totalBytes)
					dt := now.Sub(startTime).Seconds()
					if dt > 0 {
						avgSpeed := float64(currentBytes) / dt
						fmt.Printf("[%s] (Active on < 3с) Avg: %.2f B/sec\n", clientAddr, avgSpeed)
					}
				}
				return
			}
		}
	}()
	defer func() {
		close(stopMonitor)
		<-monitorDone
	}()

	savedName, err := saveUpload(protocol.WithIdleTimeout(conn, protocol.TransferIdleTimeout), "uploads", filename, filesize, &totalBytes)
	if err != nil {
		saveErr := fmt.Errorf("save file: %w", err)
		if responseErr := protocol.SendResponse(conn, false, "Could not save file"); responseErr != nil {
			return errors.Join(saveErr, fmt.Errorf("send error response: %w", responseErr))
		}
		return saveErr
	}

	fmt.Printf("[%s] File '%s' saved successfully\n", clientAddr, savedName)
	if err := protocol.SendResponse(conn, true, fmt.Sprintf("Saved as %s", savedName)); err != nil {
		return fmt.Errorf("send confirmation for saved file %q: %w", savedName, err)
	}
	return nil
}
