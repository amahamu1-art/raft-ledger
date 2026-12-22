// Package store makes the ledger durable. Once a write returns success, it
// survives a crash.
package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"raft-ledger/ledger"
	"raft-ledger/wal"
)

// maxBatch is the most writes that may share one fsync. It keeps a full batch of
// the largest possible commands below wal.MaxRecordSize.
const maxBatch = 128

// ErrStopped means the store no longer accepts writes. A write that gets this
// error may or may not have been saved. The client can find out by sending it
// again with the same ID after a restart.
var ErrStopped = errors.New("store has stopped; the write may or may not have been saved, retry it with the same ID")

// command is one change to the ledger. Exactly one field is set.
type command struct {
	CreateAccount *ledger.Account     `json:"create_account,omitempty"`
	Post          *ledger.Transaction `json:"post,omitempty"`
}

func (c command) apply(b *ledger.Batch) (replayed bool, err error) {
	switch {
	case c.CreateAccount != nil:
		return b.CreateAccount(*c.CreateAccount)
	case c.Post != nil:
		return b.Post(*c.Post)
	}
	return false, errors.New("empty command")
}

// request is a command waiting for its result.
type request struct {
	command  command
	replayed bool
	err      error
	done     chan struct{} // closed once replayed and err are set
}

// Store is a ledger backed by a write-ahead log. It is safe for concurrent use.
//
// One goroutine, run, does all the writing. It takes every write that is
// waiting, validates them, appends them to the log, fsyncs once, applies them
// in memory, and then replies to all of them. This is called group commit: while
// one fsync runs, new writes queue up and share the next one. Nothing else changes the ledger, so what was validated is still true when it
// is applied.
type Store struct {
	mu     sync.RWMutex // run holds it to change ledger; readers hold it to read
	ledger *ledger.Ledger
	log    *wal.Log

	maxBatch int
	requests chan *request
	quit     chan struct{} // closed by Close to stop run
	quitOnce sync.Once
	stopped  chan struct{} // closed when run has ended
	err      error         // why run ended by itself; read only after stopped
}

// Open rebuilds the ledger from the log at path and starts accepting writes.
func Open(fs wal.FS, path string) (*Store, error) {
	s, err := load(fs, path, maxBatch)
	if err != nil {
		return nil, err
	}
	go s.run()
	return s, nil
}

// load does everything Open does except start the writer.
func load(fs wal.FS, path string, maxBatch int) (*Store, error) {
	log, records, err := wal.Open(fs, path)
	if err != nil {
		return nil, err
	}
	l, err := replay(records)
	if err != nil {
		log.Close()
		return nil, fmt.Errorf("replay %s: %w", path, err)
	}
	return &Store{
		ledger:   l,
		log:      log,
		maxBatch: maxBatch,
		requests: make(chan *request),
		quit:     make(chan struct{}),
		stopped:  make(chan struct{}),
	}, nil
}

// replay applies every logged command. Only commands that changed the ledger
// are logged, so anything else means the log and this program disagree.
func replay(records [][]byte) (*ledger.Ledger, error) {
	l := ledger.New()
	for i, record := range records {
		var commands []command
		dec := json.NewDecoder(bytes.NewReader(record))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&commands); err != nil {
			return nil, fmt.Errorf("record %d: %w", i, err)
		}
		b := l.Begin()
		for _, c := range commands {
			replayed, err := c.apply(b)
			if err != nil {
				return nil, fmt.Errorf("record %d: %w", i, err)
			}
			if replayed {
				return nil, fmt.Errorf("record %d: command was logged twice", i)
			}
		}
		b.Commit()
	}
	return l, nil
}

// CreateAccount creates an account and returns once it is durable.
func (s *Store) CreateAccount(a ledger.Account) (replayed bool, err error) {
	return s.submit(command{CreateAccount: &a})
}

// Post posts a transaction and returns once it is durable.
func (s *Store) Post(tx ledger.Transaction) (replayed bool, err error) {
	return s.submit(command{Post: &tx})
}

func (s *Store) submit(c command) (replayed bool, err error) {
	r := &request{command: c, done: make(chan struct{})}
	select {
	case s.requests <- r:
		<-r.done // run always answers a request it has received
		return r.replayed, r.err
	case <-s.stopped:
		return false, ErrStopped
	}
}

func (s *Store) run() {
	defer close(s.stopped)
	for {
		select {
		case <-s.quit:
			return
		case r := <-s.requests:
			if err := s.write(s.gather(r)); err != nil {
				s.err = err
				return
			}
		}
	}
}

// gather adds the requests that are waiting right now to the first one. It never
// waits for more, so a lone client is not slowed down.
func (s *Store) gather(first *request) []*request {
	group := []*request{first}
	for len(group) < s.maxBatch {
		select {
		case r := <-s.requests:
			group = append(group, r)
		default:
			return group
		}
	}
	return group
}

// write handles a group of requests with at most one fsync. An error means the
// log has failed and the store must stop.
func (s *Store) write(requests []*request) error {
	// Validate. The changes are staged, so readers cannot see them yet.
	batch := s.ledger.Begin()
	var accepted []command
	for _, r := range requests {
		r.replayed, r.err = r.command.apply(batch)
		if r.err == nil && !r.replayed {
			accepted = append(accepted, r.command)
		}
	}

	// Append and fsync. The group is one record, so a crash keeps all or none
	// of it.
	if len(accepted) > 0 {
		if err := s.save(accepted); err != nil {
			for _, r := range requests {
				r.replayed, r.err = false, ErrStopped
				close(r.done)
			}
			return err
		}
	}

	// Apply, then reply.
	s.mu.Lock()
	batch.Commit()
	s.mu.Unlock()
	for _, r := range requests {
		close(r.done)
	}
	return nil
}

func (s *Store) save(commands []command) error {
	record, err := json.Marshal(commands)
	if err != nil {
		return err
	}
	return s.log.Append(record)
}

// Balance returns an account and its balance.
func (s *Store) Balance(id string) (ledger.Account, int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ledger.Balance(id)
}

// Check compares the stored balances with the journal.
func (s *Store) Check() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ledger.Check()
}

// Counts returns the number of accounts and transactions.
func (s *Store) Counts() (accounts, transactions int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ledger.Counts()
}

// Stopped is closed when the store stops accepting writes.
func (s *Store) Stopped() <-chan struct{} { return s.stopped }

// Err returns the error that stopped the store, or nil if Close did. Call it
// only after Stopped is closed.
func (s *Store) Err() error { return s.err }

// Close stops the store. Every acknowledged write is already on disk.
func (s *Store) Close() error {
	s.quitOnce.Do(func() { close(s.quit) })
	<-s.stopped
	return s.log.Close()
}
