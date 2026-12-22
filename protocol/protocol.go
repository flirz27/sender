package protocol

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"time"
)

/*PROTOCOL*/
/*
from client:
1. len of filename 4 byte
2. filename in utf8
3. size of file 8 byte
4. file payload
from server:
1. status byte, one byte ofc
2. length of answer 4 byte
3. answer
*/

func SendHeader(conn net.Conn, filename string, filesize uint64) error {
	nameBytes := []byte(filename)
	if len(nameBytes) > 4096 {
		return io.ErrShortBuffer
	}
	if err := conn.SetWriteDeadline(time.Now().Add(headerTimeout)); err != nil {
		return fmt.Errorf("set header write deadline: %w", err)
	}

	err := binary.Write(conn, binary.BigEndian, uint32(len(nameBytes)))
	if err != nil {
		return err
	}

	if _, err := conn.Write(nameBytes); err != nil {
		return err
	}

	if err := binary.Write(conn, binary.BigEndian, filesize); err != nil {
		return err
	}
	return nil
}

func ReadHeader(conn net.Conn) (string, uint64, error) {
	if err := conn.SetReadDeadline(time.Now().Add(headerTimeout)); err != nil {
		return "", 0, fmt.Errorf("set header read deadline: %w", err)
	}

	var nameLen uint32
	if err := binary.Read(conn, binary.BigEndian, &nameLen); err != nil {
		return "", 0, err
	}
	if nameLen > 4096 {
		return "", 0, io.ErrUnexpectedEOF
	}
	nameBytes := make([]byte, nameLen)
	if _, err := io.ReadFull(conn, nameBytes); err != nil {
		return "", 0, err
	}

	var filesize uint64
	if err := binary.Read(conn, binary.BigEndian, &filesize); err != nil {
		return "", 0, err
	}
	return string(nameBytes), filesize, nil
}

func SendResponse(conn net.Conn, success bool, message string) error {
	if err := conn.SetWriteDeadline(time.Now().Add(responseWriteTimeout)); err != nil {
		return fmt.Errorf("set response write deadline: %w", err)
	}

	status := byte(0)
	if success {
		status = 1
	}
	if _, err := conn.Write([]byte{status}); err != nil {
		return err
	}

	msgBytes := []byte(message)
	if err := binary.Write(conn, binary.BigEndian, uint32(len(msgBytes))); err != nil {
		return err
	}
	if _, err := conn.Write(msgBytes); err != nil {
		return err
	}
	return nil
}

func ReadResponse(conn net.Conn) (bool, string, error) {
	if err := conn.SetReadDeadline(time.Now().Add(responseReadTimeout)); err != nil {
		return false, "", fmt.Errorf("set response read deadline: %w", err)
	}

	status := make([]byte, 1)
	if _, err := io.ReadFull(conn, status); err != nil {
		return false, "", err
	}

	var msgLen uint32
	if err := binary.Read(conn, binary.BigEndian, &msgLen); err != nil {
		return false, "", err
	}
	if msgLen > 4096 {
		return false, "", io.ErrUnexpectedEOF
	}

	msgBytes := make([]byte, msgLen)
	if _, err := io.ReadFull(conn, msgBytes); err != nil {
		return false, "", err
	}

	return status[0] == 1, string(msgBytes), nil
}
