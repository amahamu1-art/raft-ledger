// Package wal is a write-ahead log: an append-only file of records that
// survives crashes. It does not know what the records mean.
//
// Each record on disk is:
//
//	length   4 bytes, little endian, number of payload bytes
//	checksum 4 bytes, little endian, CRC32C of the length and the payload
//	payload
//
// Append writes one record and fsyncs it before returning. So a record is only
// ever written after the one before it is safely on disk. Recovery relies on
// this to tell the two kinds of damage apart:
//
//   - Damage with nothing valid after it is a write that a crash cut short. It
//     was never acknowledged, so it is removed.
//   - Damage with a valid record after it cannot come from a crash. Data that
//     was once safe has changed, so Open refuses to continue.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"path/filepath"
)

const (
	headerSize = 8

	// MaxRecordSize is the largest payload allowed. Without a limit, a damaged
	// length could claim that a record is gigabytes long.
	MaxRecordSize = 16 << 20
)

// ErrCorrupt means that data which had been safely stored is now damaged.
var ErrCorrupt = errors.New("log is corrupt")

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Log is an open log file. It is not safe for concurrent use.
type Log struct {
	file File
	err  error // the first write or fsync error; the log is unusable after it
}

// Open opens the log at path, creating it if needed, and returns the payloads
// of all complete records.
func Open(fs FS, path string) (*Log, [][]byte, error) {
	file, err := fs.Open(path)
	if err != nil {
		return nil, nil, err
	}
	records, err := recoverFile(fs, file, path)
	if err != nil {
		file.Close()
		return nil, nil, fmt.Errorf("open log %s: %w", path, err)
	}
	return &Log{file: file}, records, nil
}

func recoverFile(fs FS, file File, path string) ([][]byte, error) {
	// Fsyncing a new file saves its contents but not its name. The name lives
	// in the directory, so the directory needs its own fsync.
	if err := fs.SyncDir(filepath.Dir(path)); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(file)
	if err != nil {
		return nil, err
	}
	records, validSize, err := parse(data)
	if err != nil {
		return nil, err
	}
	if validSize < len(data) {
		if err := file.Truncate(int64(validSize)); err != nil {
			return nil, err
		}
	}
	// If only the process crashed, the last record may still be in the
	// operating system's memory and not on disk. Make it safe before anyone
	// acts on it.
	if err := file.Sync(); err != nil {
		return nil, err
	}
	return records, nil
}

// parse returns the records at the start of data and how many bytes they use.
func parse(data []byte) (records [][]byte, validSize int, err error) {
	offset := 0
	for {
		payload, ok := recordAt(data[offset:])
		if !ok {
			break
		}
		records = append(records, payload)
		offset += headerSize + len(payload)
	}
	// Whatever is left is damaged. Its length field cannot be trusted, so try
	// every later position when looking for a valid record.
	for i := offset + 1; i < len(data); i++ {
		if _, ok := recordAt(data[i:]); ok {
			return nil, 0, fmt.Errorf("%w: bad record at byte %d, but a valid one at byte %d", ErrCorrupt, offset, i)
		}
	}
	return records, offset, nil
}

// recordAt returns the payload of the record at the start of data, if there is
// a complete and undamaged one.
func recordAt(data []byte) (payload []byte, ok bool) {
	if len(data) < headerSize {
		return nil, false
	}
	length := binary.LittleEndian.Uint32(data)
	// Zero is refused because a crash can leave a run of zero bytes in a file.
	if length == 0 || length > MaxRecordSize || int(length) > len(data)-headerSize {
		return nil, false
	}
	payload = data[headerSize : headerSize+int(length)]
	return payload, binary.LittleEndian.Uint32(data[4:]) == checksum(data[:4], payload)
}

func checksum(length, payload []byte) uint32 {
	return crc32.Update(crc32.Checksum(length, castagnoli), castagnoli, payload)
}

// Append writes one record and returns once it is safely on disk.
//
// If the write or the fsync fails, it is unknown what reached the disk. A
// second fsync can report success even though the data was lost, so Append
// never retries: every later call returns the same error.
func (l *Log) Append(payload []byte) error {
	if l.err != nil {
		return l.err
	}
	if len(payload) == 0 || len(payload) > MaxRecordSize {
		return fmt.Errorf("record of %d bytes: size must be 1 to %d", len(payload), MaxRecordSize)
	}
	record := make([]byte, headerSize, headerSize+len(payload))
	binary.LittleEndian.PutUint32(record, uint32(len(payload)))
	binary.LittleEndian.PutUint32(record[4:], checksum(record[:4], payload))
	record = append(record, payload...)

	if _, err := l.file.Write(record); err != nil {
		l.err = fmt.Errorf("write log: %w", err)
	} else if err := l.file.Sync(); err != nil {
		l.err = fmt.Errorf("fsync log: %w", err)
	}
	return l.err
}

// Close closes the file. Nothing needs saving, because Append already did.
func (l *Log) Close() error {
	return l.file.Close()
}
