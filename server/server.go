// Package server runs one node of the cluster: a replica, its log on disk, and
// HTTP for clients and for the other nodes.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"time"

	"raft-ledger/ledger"
	"raft-ledger/raft"
	"raft-ledger/replica"
	"raft-ledger/wal"
)

const (
	maxClientBody  = 64 << 10
	maxPeerBody    = wal.MaxRecordSize
	requestTimeout = 3 * time.Second
)

// Config describes a node.
type Config struct {
	ID      int
	Members map[int]string // every node's host:port, including this one's
	DataDir string         // created if missing, but its parent must exist

	// The rest is optional.
	Listener          net.Listener            // default: listen on this node's address
	Blocked           func(from, to int) bool // simulates broken links between nodes
	MaxBatch          int                     // writes per fsync; default raft.MaxProposal
	HeartbeatInterval time.Duration           // default 100ms
	ElectionTimeout   time.Duration           // default 500ms
}

// Server is a running node.
type Server struct {
	cfg       Config
	storage   *raft.FileStorage
	transport *transport
	runner    *replica.Runner
	http      *http.Server
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

// Start starts a node, recovering whatever is in its data directory.
func Start(cfg Config) (*Server, error) {
	if cfg.MaxBatch == 0 {
		cfg.MaxBatch = raft.MaxProposal
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 100 * time.Millisecond
	}
	if cfg.ElectionTimeout == 0 {
		cfg.ElectionTimeout = 500 * time.Millisecond
	}
	if err := makeDir(cfg.DataDir); err != nil {
		return nil, err
	}
	// The ID is part of the name, so that a node cannot start with another
	// node's votes.
	storage, err := raft.OpenFileStorage(wal.OS{}, filepath.Join(cfg.DataDir, fmt.Sprintf("raft-%d.wal", cfg.ID)))
	if err != nil {
		return nil, err
	}
	if cfg.Listener == nil {
		if cfg.Listener, err = net.Listen("tcp", cfg.Members[cfg.ID]); err != nil {
			storage.Close()
			return nil, err
		}
	}

	s := &Server{cfg: cfg, storage: storage, transport: newTransport(cfg.ID, cfg.Members, cfg.Blocked)}
	var members []int
	for id := range cfg.Members {
		members = append(members, id)
	}
	slices.Sort(members)
	s.runner, err = replica.Run(raft.Config{
		ID: cfg.ID, Members: members,
		Storage: storage, Transport: s.transport, Clock: realClock{},
		Rand:              rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
		HeartbeatInterval: cfg.HeartbeatInterval, ElectionTimeout: cfg.ElectionTimeout,
	}, cfg.MaxBatch)
	if err != nil {
		s.transport.stop()
		storage.Close()
		cfg.Listener.Close()
		return nil, err
	}
	s.http = &http.Server{Handler: s.handler(), ReadTimeout: 10 * time.Second}
	go s.http.Serve(cfg.Listener) // ends when Stop closes it
	return s, nil
}

// Stop ends the node at once, as a crash would. Nothing needs saving, because
// every promise this node has made is already on disk.
func (s *Server) Stop() {
	s.http.Close()
	s.runner.Stop()
	s.transport.stop()
	s.storage.Close()
}

// Failed is closed if the node stops by itself, which happens when its disk
// fails. Err then says why.
func (s *Server) Failed() <-chan struct{} { return s.runner.Stopped() }

// Err returns the reason for Failed.
func (s *Server) Err() error { return s.runner.Err() }

// makeDir creates a directory and makes its name durable in the parent.
func makeDir(path string) error {
	if err := os.Mkdir(path, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return wal.OS{}.SyncDir(filepath.Dir(filepath.Clean(path)))
}

func (s *Server) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /accounts", s.createAccount)
	mux.HandleFunc("GET /accounts/{id}", s.getAccount)
	mux.HandleFunc("POST /transactions", s.postTransaction)
	mux.HandleFunc("GET /check", s.check)
	mux.HandleFunc("GET /status", s.status)
	mux.HandleFunc("POST /raft", s.raftMessage)
	return mux
}

// WriteReply is the reply to a successful write.
type WriteReply struct {
	ID       string `json:"id"`
	Replayed bool   `json:"replayed"`
}

// AccountReply is the reply to GET /accounts/{id}.
type AccountReply struct {
	ledger.Account
	Balance int64 `json:"balance"`
}

// ErrorReply is the reply to a failed request. Leader is the address of the
// leader, if this node is not it and knows who is.
type ErrorReply struct {
	Error  string `json:"error"`
	Leader string `json:"leader,omitempty"`
}

// StatusReply describes this node's own state, which may be behind.
type StatusReply struct {
	ID            int       `json:"id"`
	Role          raft.Role `json:"role"`
	Term          uint64    `json:"term"`
	Leader        int       `json:"leader"`
	LastIndex     uint64    `json:"last_index"`
	CommitIndex   uint64    `json:"commit_index"`
	Applied       uint64    `json:"applied"`
	Accounts      int       `json:"accounts"`
	Transactions  int       `json:"transactions"`
	CustomerTotal int64     `json:"customer_total"`
}

// CheckReply is the result of checking this node's own ledger.
type CheckReply struct {
	OK           bool   `json:"ok"`
	Error        string `json:"error,omitempty"`
	Accounts     int    `json:"accounts"`
	Transactions int    `json:"transactions"`
	Digest       string `json:"digest"`
}

func (s *Server) createAccount(w http.ResponseWriter, r *http.Request) {
	var a ledger.Account
	if readJSON(w, r, &a) {
		s.write(w, r, a.ID, replica.Command{CreateAccount: &a})
	}
}

func (s *Server) postTransaction(w http.ResponseWriter, r *http.Request) {
	var tx ledger.Transaction
	if readJSON(w, r, &tx) {
		s.write(w, r, tx.ID, replica.Command{Post: &tx})
	}
}

func (s *Server) write(w http.ResponseWriter, r *http.Request, id string, c replica.Command) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	replayed, err := s.runner.Write(ctx, c)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	status := http.StatusCreated
	if replayed {
		status = http.StatusOK
	}
	writeJSON(w, status, WriteReply{ID: id, Replayed: replayed})
}

func (s *Server) getAccount(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	a, balance, err := s.runner.Balance(ctx, r.PathValue("id"))
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, AccountReply{a, balance})
}

// check holds up the node while it runs, so it is for tests and debugging.
func (s *Server) check(w http.ResponseWriter, r *http.Request) {
	reply := CheckReply{OK: true}
	err := s.runner.Local(func(r *replica.Replica) {
		l := r.Ledger()
		if err := l.Check(); err != nil {
			reply.OK, reply.Error = false, err.Error()
		}
		reply.Accounts, reply.Transactions = l.Counts()
		reply.Digest = l.Digest()
	})
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	status := http.StatusOK
	if !reply.OK {
		status = http.StatusInternalServerError
	}
	writeJSON(w, status, reply)
}

// Status returns this node's own state.
func (s *Server) Status() (StatusReply, error) {
	var reply StatusReply
	err := s.runner.Local(func(r *replica.Replica) {
		st := r.Status()
		reply = StatusReply{
			ID: st.ID, Role: st.Role, Term: st.Term, Leader: st.Leader,
			LastIndex: st.LastIndex, CommitIndex: st.CommitIndex, Applied: st.Applied,
			CustomerTotal: r.Ledger().CustomerTotal(),
		}
		reply.Accounts, reply.Transactions = r.Ledger().Counts()
	})
	return reply, err
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	reply, err := s.Status()
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, reply)
}

// raftMessage takes a message from another node. The answer, if any, travels
// back as a message of its own.
func (s *Server) raftMessage(w http.ResponseWriter, r *http.Request) {
	var m raft.Message
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxPeerBody)).Decode(&m); err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorReply{Error: err.Error()})
		return
	}
	s.runner.Deliver(m)
	w.WriteHeader(http.StatusNoContent)
}

// readJSON decodes the request body, or replies with an error and returns false.
// Fractional amounts are refused because they do not fit in an int64.
func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxClientBody))
	dec.DisallowUnknownFields()
	err := dec.Decode(v)
	if err == nil {
		if _, extra := dec.Token(); extra != io.EOF {
			err = errors.New("unexpected data after the JSON value")
		}
	}
	if err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorReply{Error: "bad JSON: " + err.Error()})
		return false
	}
	return true
}

func (s *Server) writeError(w http.ResponseWriter, r *http.Request, err error) {
	reply := ErrorReply{Error: err.Error()}
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, ledger.ErrInvalid):
		status = http.StatusBadRequest
	case errors.Is(err, ledger.ErrUnknownAccount):
		status = http.StatusNotFound
	case errors.Is(err, ledger.ErrConflict):
		status = http.StatusConflict
	case errors.Is(err, ledger.ErrInsufficientFunds):
		status = http.StatusUnprocessableEntity
	case errors.Is(err, replica.ErrTimeout):
		status = http.StatusGatewayTimeout
	case errors.Is(err, replica.ErrLost), errors.Is(err, replica.ErrStopped):
		status = http.StatusServiceUnavailable
	case errors.Is(err, replica.ErrNotLeader):
		status = http.StatusServiceUnavailable
		if st, err := s.Status(); err == nil && st.Leader != 0 && st.Leader != s.cfg.ID {
			// 307 makes clients such as "curl -L" repeat the same request there.
			status = http.StatusTemporaryRedirect
			reply.Leader = s.cfg.Members[st.Leader]
			w.Header().Set("Location", "http://"+reply.Leader+r.URL.RequestURI())
		}
	}
	writeJSON(w, status, reply)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v) // an error here means the client has gone away
}
