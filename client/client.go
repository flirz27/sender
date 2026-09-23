package main

import (
	"fmt"
	"io"
	"net"
	"os"
	
	. "sender/protocol"
)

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

	written, err := io.Copy(conn, file)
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
