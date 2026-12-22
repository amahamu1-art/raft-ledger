package raft

import (
	"encoding/json"
	"errors"
	"fmt"

	"raft-ledger/wal"
)

// State is what a node must remember across a crash, apart from its log.
type State struct {
	Term     uint64 `json:"term"`      // the latest term this node has seen
	VotedFor int    `json:"voted_for"` // who it voted for in Term, or 0
}

// Update is one change to a node's persistent state.
type Update struct {
	State State `json:"state"`
	// If From is not 0, the log is cut before index From and Entries are put
	// there. If it is 0, the log stays as it is.
	From    uint64  `json:"from,omitempty"`
	Entries []Entry `json:"entries,omitempty"`
}

// Storage keeps a node's persistent state.
type Storage interface {
	// Load returns the state and the log as of the last Save. The caller owns
	// the returned slice.
	Load() (State, []Entry)
	// Save returns once the whole update is safely on disk. A crash during Save
	// must leave either all of it or none. After an error, what is on disk is
	// unknown and the storage must not be used again.
	Save(Update) error
}

// FileStorage keeps updates in a write-ahead log, one per record.
//
// Raft sometimes has to remove entries. The file itself is never cut for that:
// a new record says from where the log is replaced, and reading all the records
// in order gives the current log. So a crash can never leave a half-removed log.
type FileStorage struct {
	log     *wal.Log
	state   State   // as read when the file was opened
	entries []Entry // as read when the file was opened
}

// OpenFileStorage opens the file at path, creating it if needed.
func OpenFileStorage(fs wal.FS, path string) (*FileStorage, error) {
	log, records, err := wal.Open(fs, path)
	if err != nil {
		return nil, err
	}
	s := &FileStorage{log: log}
	for i, data := range records {
		if err := s.replay(data); err != nil {
			log.Close()
			return nil, fmt.Errorf("%s: record %d: %w", path, i, err)
		}
	}
	return s, nil
}

func (s *FileStorage) replay(data []byte) error {
	var u Update
	if err := json.Unmarshal(data, &u); err != nil {
		return err
	}
	if u.State.Term < s.state.Term || u.State.Term == 0 {
		return errors.New("the term went backwards")
	}
	s.state = u.State
	if u.From == 0 {
		return nil
	}
	if u.From > uint64(len(s.entries))+1 {
		return fmt.Errorf("entries start at %d but the log ends at %d", u.From, len(s.entries))
	}
	s.entries = append(s.entries[:u.From-1], u.Entries...)
	return nil
}

// Load implements Storage. Call it once, before the first Save.
func (s *FileStorage) Load() (State, []Entry) {
	entries := s.entries
	s.entries = nil // the node keeps the log in memory from now on
	return s.state, entries
}

// Save implements Storage.
func (s *FileStorage) Save(u Update) error {
	data, err := json.Marshal(u)
	if err != nil {
		return err
	}
	return s.log.Append(data)
}

// Close closes the file.
func (s *FileStorage) Close() error { return s.log.Close() }
