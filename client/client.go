package main

import (
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"sender/protocol"
)

const connectTimeout = 10 * time.Second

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

func formatBytes(b uint64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := uint64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(b)/float64(div), "KMGTPE"[exp])
}

func drawProgressBar(sent uint64, total uint64, speed float64) {
	var percent float64
	if total > 0 {
		percent = float64(sent) / float64(total) * 100
	}
	if percent > 100 {
		percent = 100
	}

	barWidth := 30
	filled := int(percent / 100 * float64(barWidth))
	if filled > barWidth {
		filled = barWidth
	}
	bar := strings.Repeat("█", filled) + strings.Repeat("░", barWidth-filled)

	fmt.Printf("\r[%s] %5.1f%% | %s / %s | %s/s",
		bar,
		percent,
		formatBytes(sent),
		formatBytes(total),
		formatBytes(uint64(speed)),
	)
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) != 3 {
		return fmt.Errorf("usage: client <file_path> <address> <port>")
	}

	path := args[0]
	host := args[1]
	port := args[2]

	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open input file: %w", err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "close input file: %v\n", err)
		}
	}()

	stat, err := file.Stat()
	if err != nil {
		return fmt.Errorf("stat input file: %w", err)
	}

	filesize := uint64(stat.Size())
	filename := stat.Name()

	conn, err := net.DialTimeout("tcp", host+":"+port, connectTimeout)
	if err != nil {
		return fmt.Errorf("connect to server: %w", err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "close connection: %v\n", err)
		}
	}()

	message, err := sendFile(conn, file, filename, filesize)
	if err != nil {
		return err
	}

	fmt.Printf("Success: %s\n", message)
	return nil
}

func sendFile(conn net.Conn, file io.Reader, filename string, filesize uint64) (string, error) {
	if err := protocol.SendHeader(conn, filename, filesize); err != nil {
		return "", fmt.Errorf("send header: %w", err)
	}

	var sentBytes uint64
	stopProgress := make(chan struct{})
	progressDone := make(chan struct{})
	go func() {
		defer close(progressDone)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()

		var lastBytes uint64 = 0
		lastTime := time.Now()

		for {
			select {
			case <-ticker.C:
				now := time.Now()
				current := atomic.LoadUint64(&sentBytes)
				dt := now.Sub(lastTime).Seconds()

				var speed float64
				if dt > 0 {
					speed = float64(current-lastBytes) / dt
				}
				drawProgressBar(current, filesize, speed)

				lastBytes = current
				lastTime = now

			case <-stopProgress:
				finalBytes := atomic.LoadUint64(&sentBytes)
				drawProgressBar(finalBytes, filesize, 0)
				fmt.Println()
				return
			}
		}
	}()

	countingConn := &CountingWriter{
		writer: protocol.WithIdleTimeout(conn, protocol.TransferIdleTimeout),
		count:  &sentBytes,
	}

	written, err := io.Copy(countingConn, file)
	close(stopProgress)
	<-progressDone

	if err != nil {
		return "", fmt.Errorf("send file: %w", err)
	}

	if uint64(written) != filesize {
		return "", fmt.Errorf("sent %d bytes, expected %d", written, filesize)
	}

	success, message, err := protocol.ReadResponse(conn)
	if err != nil {
		return "", fmt.Errorf("read server response: %w", err)
	}
	if !success {
		return "", fmt.Errorf("server rejected upload: %s", message)
	}

	return message, nil
}
