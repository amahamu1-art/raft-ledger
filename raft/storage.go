package raft

import (
	"encoding/json"
	"fmt"

	"raft-ledger/wal"
)

// State is what a node must remember across a crash, apart from its log.
type State struct {
	Term     uint64 `json:"term"`      // the latest term this node has seen
	VotedFor int    `json:"voted_for"` // who it voted for in Term, or 0
}

// Storage keeps a node's persistent state.
type Storage interface {
	// Load returns the last saved state, or the zero State if there is none.
	Load() State
	// Save returns once the state is safely on disk. After an error, what is
	// on disk is unknown and the storage must not be used again.
	Save(State) error
}

// record is one record of the log file.
type record struct {
	State *State `json:"state"`
}

// FileStorage keeps the state in a write-ahead log. Each Save adds a record and
// the last one wins, so a crash during a Save leaves the previous one intact.
type FileStorage struct {
	log   *wal.Log
	state State
}

// OpenFileStorage opens the file at path, creating it if needed.
func OpenFileStorage(fs wal.FS, path string) (*FileStorage, error) {
	log, records, err := wal.Open(fs, path)
	if err != nil {
		return nil, err
	}
	s := &FileStorage{log: log}
	for i, data := range records {
		var r record
		if err := json.Unmarshal(data, &r); err != nil || r.State == nil {
			log.Close()
			return nil, fmt.Errorf("%s: record %d is not a raft state: %v", path, i, err)
		}
		s.state = *r.State
	}
	return s, nil
}

// Load implements Storage.
func (s *FileStorage) Load() State { return s.state }

// Save implements Storage.
func (s *FileStorage) Save(state State) error {
	data, err := json.Marshal(record{State: &state})
	if err != nil {
		return err
	}
	if err := s.log.Append(data); err != nil {
		return err
	}
	s.state = state
	return nil
}

// Close closes the file.
func (s *FileStorage) Close() error { return s.log.Close() }
