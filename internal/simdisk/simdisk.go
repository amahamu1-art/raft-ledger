// Package simdisk is a simulated disk for crash tests.
//
// Killing a process does not test fsync, because the operating system still
// holds the written data and saves it later. This disk models a power cut:
// anything not fsynced can be lost.
package simdisk

import (
	"errors"
	"io"
	"path/filepath"
	"sync"

	"raft-ledger/wal"
)

// ErrCrashed is returned by every operation between a crash and Restart.
var ErrCrashed = errors.New("simulated crash")

// Disk implements wal.FS in memory. It is safe for concurrent use.
type Disk struct {
	mu      sync.Mutex
	files   map[string]*file
	ops     int // writes, truncates and syncs so far
	crashAt int // crash during this operation; 0 means never
	crashed bool
	syncErr error
	lying   bool
	syncs   int
}

type file struct {
	data       []byte // what a running program sees
	durable    []byte // what is certain to survive a crash
	rewritten  bool   // whether data no longer starts with durable
	nameSynced bool   // whether the directory entry would survive too
}

// New returns an empty disk.
func New() *Disk {
	return &Disk{files: make(map[string]*file)}
}

// CrashAt makes the disk crash during its nth operation, counting from 1 since
// the disk was created. That operation returns an error.
func (d *Disk) CrashAt(n int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.crashAt = n
}

// FailSyncs makes every later Sync return err without saving anything.
func (d *Disk) FailSyncs(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.syncErr = err
}

// IgnoreSyncs makes every later Sync report success without saving anything. It
// stands for a program that forgets to call fsync.
func (d *Disk) IgnoreSyncs() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lying = true
}

// Ops returns how many operations there have been, for use with CrashAt.
func (d *Disk) Ops() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.ops
}

// Syncs returns how many times Sync was called on a file.
func (d *Disk) Syncs() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.syncs
}

// Crashed reports whether the disk is down.
func (d *Disk) Crashed() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.crashed
}

// Damage decides what a crash leaves of the bytes appended since the last sync.
type Damage func(unsynced []byte) []byte

// LoseAll drops everything that was not synced.
func LoseAll([]byte) []byte { return nil }

// KeepHalf keeps the first half: a torn write.
func KeepHalf(b []byte) []byte { return b[:len(b)/2] }

// KeepAll keeps everything: the write finished but nobody was told.
func KeepAll(b []byte) []byte { return b }

// KeepEnd zeroes the first half and keeps the rest. Disks may save blocks in
// any order.
func KeepEnd(b []byte) []byte {
	kept := make([]byte, len(b))
	copy(kept[len(b)/2:], b[len(b)/2:])
	return kept
}

// Restart applies the crash and brings the disk back up. Files opened before
// the restart must not be used again.
func (d *Disk) Restart(damage Damage) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for path, f := range d.files {
		if !f.nameSynced {
			delete(d.files, path)
			continue
		}
		survived := append([]byte(nil), f.durable...)
		if len(f.data) > len(f.durable) {
			survived = append(survived, damage(f.data[len(f.durable):])...)
		}
		f.data = survived
		f.durable = append([]byte(nil), survived...)
		f.rewritten = false
	}
	d.crashed, d.crashAt = false, 0
}

// step counts an operation and reports whether the disk is down. The caller
// must hold d.mu.
func (d *Disk) step() error {
	d.ops++
	if d.ops == d.crashAt {
		d.crashed = true
	}
	if d.crashed {
		return ErrCrashed
	}
	return nil
}

// Open implements wal.FS.
func (d *Disk) Open(path string) (wal.File, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.crashed {
		return nil, ErrCrashed
	}
	if d.files[path] == nil {
		d.files[path] = &file{}
	}
	return &handle{disk: d, file: d.files[path]}, nil
}

// SyncDir implements wal.FS.
func (d *Disk) SyncDir(dir string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.step(); err != nil {
		return err
	}
	for path, f := range d.files {
		if filepath.Dir(path) == filepath.Clean(dir) {
			f.nameSynced = true
		}
	}
	return nil
}

type handle struct {
	disk    *Disk
	file    *file
	readPos int
}

func (h *handle) Read(p []byte) (int, error) {
	h.disk.mu.Lock()
	defer h.disk.mu.Unlock()
	if h.disk.crashed {
		return 0, ErrCrashed
	}
	if h.readPos >= len(h.file.data) {
		return 0, io.EOF
	}
	n := copy(p, h.file.data[h.readPos:])
	h.readPos += n
	return n, nil
}

func (h *handle) Write(p []byte) (int, error) {
	h.disk.mu.Lock()
	defer h.disk.mu.Unlock()
	if h.disk.crashed {
		return 0, ErrCrashed
	}
	// The bytes may reach the disk even if the crash happens during this call.
	h.file.data = append(h.file.data, p...)
	if err := h.disk.step(); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (h *handle) Truncate(size int64) error {
	h.disk.mu.Lock()
	defer h.disk.mu.Unlock()
	if err := h.disk.step(); err != nil {
		return err
	}
	h.file.data = h.file.data[:size]
	if int(size) < len(h.file.durable) {
		h.file.rewritten = true
	}
	return nil
}

func (h *handle) Sync() error {
	h.disk.mu.Lock()
	defer h.disk.mu.Unlock()
	h.disk.syncs++
	if err := h.disk.step(); err != nil {
		return err
	}
	if h.disk.syncErr != nil {
		return h.disk.syncErr
	}
	if !h.disk.lying {
		if h.file.rewritten {
			h.file.durable, h.file.rewritten = nil, false
		}
		// Copy only what is new, so that a long log does not slow down each sync.
		h.file.durable = append(h.file.durable, h.file.data[len(h.file.durable):]...)
	}
	return nil
}

func (h *handle) Close() error { return nil }
