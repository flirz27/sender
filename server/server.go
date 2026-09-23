package main

import (
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"
	. "sender/protocol"
)

type CountingWriter struct {
	writer io.Writer 
	count *uint64
}

func (cw *CountingWriter) Write(p []byte) (int, error) {
	n, err := cw.writer.Write(p)
	if n > 0 {
		atomic.AddUint64(cw.count, uint64(n))
	}
	
	return n, err
}

func main() {
	if len(os.Args) != 2 {
		fmt.Println("Usage: server <port>")
		os.Exit(1)
	}
	port := os.Args[1]

	if err := os.MkdirAll("uploads", 0755); err != nil {
		fmt.Printf("error when create umploads dir: %v\n", err)
		os.Exit(1)
	}

	listener, err := net.Listen("tcp", ":"+port)
	if err != nil {
		fmt.Printf("error when try to listen: %v\n", err)
		os.Exit(1)
	}
	defer listener.Close()

	fmt.Printf("Server runing on %s port\n", port)

	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Printf("error when accept connection: %v\n", err)
			continue
		}
		go handleClient(conn)
	}
}

func handleClient(conn net.Conn) {
	defer conn.Close()
	clientAddr := conn.RemoteAddr().String()
	fmt.Printf("[%s] connect establish\n", clientAddr)

	filename, filesize, err := ReadHeader(conn)
	if err != nil {
		fmt.Printf("[%s] error when reading header: %v\n", clientAddr, err)
		return
	}

	cleanName := filepath.Base(filename)
	if cleanName == "." || cleanName == "/" {
		cleanName = "sanFranDiskofile"
	}
	savePath := filepath.Join("uploads", cleanName)

	file, err := os.Create(savePath)
	if err != nil {
		fmt.Printf("[%s] error when create a file: %v\n", clientAddr, err)
		SendResponse(conn, false, "creating file error on server")
		return
	}
	defer file.Close()

	var totalBytes uint64
	startTime := time.Now()
	lastReportTime := startTime
	var lastReportBytes uint64 = 0
	reportCount := 0

	stopMonitor := make(chan struct{})
	go func() {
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
	defer close(stopMonitor)

	countingFile := &CountingWriter{
		writer: file,
		count: &totalBytes,
	}

	written, err := io.CopyN(countingFile, conn, int64(filesize))
	

	if err != nil && err != io.EOF {
		fmt.Printf("[%s] Error when reading file: %v\n", clientAddr, err)
		SendResponse(conn, false, "Transmition error")
		return
	}

	if uint64(written) != filesize {
		fmt.Printf("[%s] Size not matching. Expect: %d, Recieved: %d\n", clientAddr, filesize, written)
		SendResponse(conn, false, "Size not match")
		return
	}

	fmt.Printf("[%s] File '%s' saved succesful\n", clientAddr, cleanName)
	SendResponse(conn, true, "Succesful saved")
}
