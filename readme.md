# Sender

A learning project in Go for transferring files over TCP. The client sends a file and displays upload progress. The server handles concurrent connections, saves uploaded files, and reports transfer speeds.

The project explores TCP streams, a custom binary protocol, goroutines, and streaming I/O. It uses only the Go standard library.

## Features

- Streaming file transfers without loading the entire file into memory.
- A separate goroutine for each client connection.
- Client-side upload progress and instantaneous transfer speed.
- Server-side instantaneous and average reception speeds.
- Unique destination filenames, including concurrent uploads with the same original filename.
- Temporary files for incoming uploads, with cleanup after interrupted or failed transfers.
- Server confirmation containing the actual saved filename.

## Requirements

Go 1.24.4 or later. Run the following commands from the project root.

## Usage

Start the server in the first terminal.

```bash
go run ./server 9000
```

Send a file from a second terminal.

```bash
go run ./client /path/to/report.txt 127.0.0.1 9000
```

The client takes a file path, server address, and port. The server takes the port on which it accepts connections.

The server creates an `uploads` directory relative to its working directory. For example, `report.txt` may be saved as `uploads/report-123456789.txt`. Subsequent uploads of the same file receive different suffixes. The original basename and extension are preserved, and the suffix is generated automatically.

After a successful transfer, the client displays a message such as the following.

```text
Success: Saved as report-123456789.txt
```

To connect from another computer, replace `127.0.0.1` with the server's reachable address. The server listens on the specified port on all network interfaces.

## Build

```bash
go build -o server/server ./server
go build -o client/client ./client
```

Run the compiled programs.

```bash
./server/server 9000
./client/client /path/to/report.txt 127.0.0.1 9000
```

## Protocol

Each TCP connection carries one file transfer and one server response. Numeric fields use big-endian byte order. The file body is transmitted as raw bytes.

### Client request

| Field | Size | Description |
| --- | --- | --- |
| Filename length | 4 bytes, `uint32` | Filename length in bytes, up to 4,096 |
| Filename | Variable | UTF-8 encoded filename |
| File size | 8 bytes, `uint64` | Number of bytes in the file body |
| File body | Declared file size | Raw file contents |

The maximum supported declared file size is `2^63 - 1` bytes. Actual file sizes are constrained by available disk space and the filesystem.

### Server response

| Field | Size | Description |
| --- | --- | --- |
| Status | 1 byte | `1` for success, `0` for failure |
| Message length | 4 bytes, `uint32` | Message length in bytes |
| Message | Variable | Transfer result, including the saved filename on success |

The header is read with `binary.Read` and `io.ReadFull` to handle fields split across TCP segments. The server uses `io.CopyN` to read exactly the declared number of file bytes.

## Network timeouts

| Operation | Timeout |
| --- | --- |
| Establishing a TCP connection | 10 seconds |
| Sending or receiving a header | 10 seconds for the entire header |
| Reading or writing file data | 30 seconds per operation |
| Sending the server response | 5 seconds |
| Waiting for the server response | 10 seconds |

The deadline is refreshed before each payload read or write, allowing an active file transfer to run longer than 30 seconds. When a read operation times out, the server cleans up the incomplete upload. The client reports failed transfers and exits with status code `1`.

## File storage

1. The server creates a separate temporary file named `.upload-*.part` in the `uploads` directory for each connection.
2. As data arrives, it writes to the temporary file and updates an atomic byte counter.
3. After receiving the complete file body, it closes the temporary file, checks for errors, and reserves a unique destination filename.
4. It renames the temporary file and sends confirmation to the client. If saving fails, it removes the temporary file and any reserved destination file.

Uploads with identical original filenames are saved separately. If a connection closes before all declared bytes are received, the transfer fails, and the server removes the incomplete file.

## Testing

```bash
go test ./...
go test -race ./...
go vet ./...
```

The tests cover preservation of existing files, concurrent uploads with identical filenames, cleanup after incomplete transfers (including timeouts), destination creation failures, empty files, and unsupported file sizes. They also verify that the final file appears only after the complete body has been received, that server responses are handled correctly, and that network deadlines are refreshed.

With golangci-lint installed, run the linter as well.

```bash
golangci-lint run ./...
```

## Project structure

```text
client/client.go         CLI client, file sending, and progress display
client/client_test.go    Client transfer and error handling tests
server/server.go         TCP server, connection handling, and speed monitoring
server/server_test.go    Server connection handling tests
server/upload.go         File storage, unique filenames, and temporary file cleanup
server/upload_test.go    File storage tests
protocol/protocol.go     Header and response encoding and decoding
protocol/timeout.go      Network deadlines and payload connection wrapper
protocol/timeout_test.go Network timeout tests
```

## Limitations

- The project is intended for trusted networks and currently operates without authentication or encryption.
- Transfer resumption, application-level checksums, and connection limits are currently unsupported.
- A process crash may leave temporary files on disk. Stale temporary files require manual cleanup.

## License

This project is distributed under the MIT License. See [LICENSE](LICENSE).
