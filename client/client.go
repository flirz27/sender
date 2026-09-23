package main

import (
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"time"

	. "sender/protocol"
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
	if len(os.Args) != 4 {
		fmt.Println("Usage: client <file_path> <address> <port>")
		os.Exit(1)
	}

	filepath := os.Args[1]
	host := os.Args[2]
	port := os.Args[3]

	file, err := os.Open(filepath)
	if err != nil {
		fmt.Printf("Error when openning file: %v\n", err)
		os.Exit(1)
	}
	defer file.Close()

	stat, err := file.Stat()
	if err != nil {
		fmt.Printf("Error when getting info on a file: %v\n", err)
		os.Exit(1)
	}
	filesize := uint64(stat.Size())
	filename := stat.Name()

	conn, err := net.Dial("tcp", host+":"+port)
	if err != nil {
		fmt.Printf("Error when connecting to server: %v\n", err)
		os.Exit(1)
	}
	defer conn.Close()

	if err := SendHeader(conn, filename, filesize); err != nil {
		fmt.Printf("Send header error: %v\n", err)
		return
	}

	var sentBytes uint64
	stopProgress := make(chan struct{})
	go func() {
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
	defer close(stopProgress)

	countingConn := &CountingWriter{
		writer: conn,
		count:  &sentBytes,
	}

	written, err := io.Copy(countingConn, file)
	if err != nil {
		fmt.Printf("Send file error: %v\n", err)
		return
	}

	if uint64(written) != filesize {
		fmt.Printf("Error: send %d byte of %d\n", written, filesize)
		return
	}

	success, message, err := ReadResponse(conn)
	if err != nil {
		fmt.Printf("Reading error: %v\n", err)
		return
	}

	if success {
		fmt.Printf("Success: %s\n", message)
	} else {
		fmt.Printf("Failure: %s\n", message)
	}
}
