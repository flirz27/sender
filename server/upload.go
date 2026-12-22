package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

func saveUpload(reader io.Reader, directory, filename string, filesize uint64, count *uint64) (savedName string, resultErr error) {
	if filesize > 1<<63-1 {
		return "", fmt.Errorf("file size exceeds the supported range")
	}

	file, err := os.CreateTemp(directory, ".upload-*.part")
	if err != nil {
		return "", fmt.Errorf("create temporary file: %w", err)
	}
	temporaryPath := file.Name()
	defer func() {
		if file != nil {
			if err := file.Close(); err != nil {
				resultErr = errors.Join(resultErr, fmt.Errorf("close temporary file: %w", err))
			}
		}
		if temporaryPath != "" {
			resultErr = errors.Join(resultErr, removeUploadFile(temporaryPath))
		}
	}()

	writer := &CountingWriter{writer: file, count: count}
	written, err := io.CopyN(writer, reader, int64(filesize))
	if err != nil {
		return "", fmt.Errorf("receive file: got %d of %d bytes: %w", written, filesize, err)
	}
	closeErr := file.Close()
	file = nil
	if closeErr != nil {
		return "", fmt.Errorf("close temporary file: %w", closeErr)
	}

	name := filepath.Base(filename)
	if name == "." || name == ".." || name == string(filepath.Separator) {
		name = "file"
	}
	extension := filepath.Ext(name)
	stem := strings.TrimSuffix(name, extension)
	if stem == "" {
		stem, extension = name, ""
	}

	// Reserve a unique destination before renaming, so concurrent uploads cannot
	// overwrite one another or a previously saved file.
	destination, err := os.CreateTemp(directory, stem+"-*"+extension)
	if err != nil {
		return "", fmt.Errorf("reserve destination: %w", err)
	}
	destinationPath := destination.Name()
	if err := destination.Close(); err != nil {
		return "", errors.Join(fmt.Errorf("close destination: %w", err), removeUploadFile(destinationPath))
	}
	if err := os.Rename(temporaryPath, destinationPath); err != nil {
		return "", errors.Join(fmt.Errorf("publish file: %w", err), removeUploadFile(destinationPath))
	}

	temporaryPath = ""
	return filepath.Base(destinationPath), nil
}

func removeUploadFile(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove file %q: %w", path, err)
	}
	return nil
}
