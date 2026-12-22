package wal_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"raft-ledger/internal/simdisk"
	"raft-ledger/wal"
)

func openLog(t *testing.T, path string) (*wal.Log, [][]byte) {
	t.Helper()
	log, records, err := wal.Open(wal.OS{}, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { log.Close() })
	return log, records
}

// writeLog creates a log of n records. It returns the records, the file's
// bytes, and the offset at which each record ends.
func writeLog(t *testing.T, n int) (records [][]byte, data []byte, ends []int) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "log")
	log, _ := openLog(t, path)
	for i := range n {
		r := fmt.Appendf(nil, "record %d %s", i, bytes.Repeat([]byte("x"), i*3))
		if err := log.Append(r); err != nil {
			t.Fatal(err)
		}
		records = append(records, r)
		data, _ = os.ReadFile(path)
		ends = append(ends, len(data))
	}
	return records, data, ends
}

func wantRecords(t *testing.T, got, want [][]byte) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d records, want %d", len(got), len(want))
	}
	for i := range got {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("record %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestTruncationAtEveryOffset(t *testing.T) {
	records, data, ends := writeLog(t, 6)
	path := filepath.Join(t.TempDir(), "log")
	for cut := 0; cut <= len(data); cut++ {
		if err := os.WriteFile(path, data[:cut], 0o600); err != nil {
			t.Fatal(err)
		}
		complete := 0
		for complete < len(ends) && ends[complete] <= cut {
			complete++
		}
		log, got := openLog(t, path)
		wantRecords(t, got, records[:complete])

		// The log must still be usable after the repair.
		if err := log.Append([]byte("new")); err != nil {
			t.Fatal(err)
		}
		log.Close()
		log, got = openLog(t, path)
		wantRecords(t, got, append(records[:complete:complete], []byte("new")))
		log.Close()
	}
}

func TestChangedByte(t *testing.T) {
	records, data, ends := writeLog(t, 4)
	lastStart := ends[len(ends)-2]
	path := filepath.Join(t.TempDir(), "log")
	for i := range data {
		damaged := bytes.Clone(data)
		damaged[i] ^= 0xff
		if err := os.WriteFile(path, damaged, 0o600); err != nil {
			t.Fatal(err)
		}
		log, got, err := wal.Open(wal.OS{}, path)
		if i >= lastStart {
			// Nothing follows the last record, so this looks like a torn write.
			if err != nil {
				t.Fatalf("byte %d: %v", i, err)
			}
			wantRecords(t, got, records[:len(records)-1])
			log.Close()
			continue
		}
		if !errors.Is(err, wal.ErrCorrupt) {
			t.Fatalf("byte %d: error = %v, want ErrCorrupt", i, err)
		}
		if after, _ := os.ReadFile(path); !bytes.Equal(after, damaged) {
			t.Fatalf("byte %d: Open changed a corrupt file", i)
		}
	}
}

func TestZeroesAtTheEndAreRemoved(t *testing.T) {
	records, data, _ := writeLog(t, 3)
	path := filepath.Join(t.TempDir(), "log")
	if err := os.WriteFile(path, append(data, make([]byte, 4096)...), 0o600); err != nil {
		t.Fatal(err)
	}
	_, got := openLog(t, path)
	wantRecords(t, got, records)
}

func TestFailedSyncIsNeverRetried(t *testing.T) {
	disk := simdisk.New()
	log, _, err := wal.Open(disk, "data/log")
	if err != nil {
		t.Fatal(err)
	}
	broken := errors.New("disk is broken")
	disk.FailSyncs(broken)
	before := disk.Syncs()
	if err := log.Append([]byte("a")); !errors.Is(err, broken) {
		t.Fatalf("Append error = %v, want %v", err, broken)
	}
	disk.FailSyncs(nil) // the disk now claims to work again
	if err := log.Append([]byte("b")); !errors.Is(err, broken) {
		t.Fatalf("second Append error = %v, want the first error again", err)
	}
	if got := disk.Syncs() - before; got != 1 {
		t.Errorf("Sync was called %d times, want 1", got)
	}
}

func TestRecordSizeLimits(t *testing.T) {
	log, _ := openLog(t, filepath.Join(t.TempDir(), "log"))
	if log.Append(nil) == nil {
		t.Error("an empty record was accepted")
	}
	if log.Append(make([]byte, wal.MaxRecordSize+1)) == nil {
		t.Error("an oversized record was accepted")
	}
	if err := log.Append([]byte("ok")); err != nil {
		t.Errorf("a refused record must not break the log: %v", err)
	}
}

func TestSecondOpenIsRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	openLog(t, path)
	if _, _, err := wal.Open(wal.OS{}, path); err == nil {
		t.Error("two logs were open on the same file")
	}
}

// The process dies after writing but before its fsync. The next process still
// sees the record, because the operating system has it in memory. Once Open has
// returned a record, a later power cut must not lose it.
func TestRecoveredRecordsAreMadeDurable(t *testing.T) {
	_, data, _ := writeLog(t, 1)
	disk := simdisk.New()
	file, err := disk.Open("data/log")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write(data); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		_, records, err := wal.Open(disk, "data/log")
		if err != nil {
			t.Fatal(err)
		}
		if len(records) != 1 {
			t.Fatalf("got %d records, want 1", len(records))
		}
		disk.Restart(simdisk.LoseAll)
	}
}
