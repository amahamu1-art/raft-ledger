package wal

import (
	"fmt"
	"io"
	"os"
	"syscall"
)

// FS is the part of the file system the log needs. Tests replace it with a
// simulated disk that can fail and crash.
type FS interface {
	// Open opens a file for reading from the start and writing at the end,
	// creating it if it does not exist.
	Open(path string) (File, error)
	// SyncDir makes the names of the files in a directory durable.
	SyncDir(path string) error
}

// File is an open file.
type File interface {
	io.ReadWriteCloser
	Truncate(size int64) error
	// Sync returns once everything written so far is on disk.
	Sync() error
}

// OS is the real file system.
type OS struct{}

// Open also locks the file, so that two servers cannot write to one log. The
// operating system drops the lock when the process ends, however it ends.
func (OS) Open(path string) (File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("lock %s (is another server using it?): %w", path, err)
	}
	return f, nil
}

// SyncDir implements FS.
func (OS) SyncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
