package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"

	"raft-ledger/ledger"
)

const maxBodyBytes = 64 << 10

// server turns HTTP requests into ledger calls.
type server struct {
	mu     sync.Mutex // guards ledger
	ledger *ledger.Ledger
}

func (s *server) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /accounts", s.createAccount)
	mux.HandleFunc("GET /accounts/{id}", s.getAccount)
	mux.HandleFunc("POST /transactions", s.postTransaction)
	mux.HandleFunc("GET /check", s.check)
	return mux
}

func (s *server) createAccount(w http.ResponseWriter, r *http.Request) {
	var a ledger.Account
	if !readJSON(w, r, &a) {
		return
	}
	s.mu.Lock()
	replayed, err := s.ledger.CreateAccount(a)
	s.mu.Unlock()
	writeResult(w, a.ID, replayed, err)
}

func (s *server) postTransaction(w http.ResponseWriter, r *http.Request) {
	var tx ledger.Transaction
	if !readJSON(w, r, &tx) {
		return
	}
	s.mu.Lock()
	replayed, err := s.ledger.Post(tx)
	s.mu.Unlock()
	writeResult(w, tx.ID, replayed, err)
}

func (s *server) getAccount(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	a, balance, err := s.ledger.Balance(r.PathValue("id"))
	s.mu.Unlock()
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		ledger.Account
		Balance int64 `json:"balance"`
	}{a, balance})
}

func (s *server) check(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	err := s.ledger.Check()
	accounts, transactions := s.ledger.Counts()
	s.mu.Unlock()
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "accounts": accounts, "transactions": transactions})
}

// readJSON decodes the request body, or replies with an error and returns false.
// Fractional amounts are refused because they do not fit in an int64.
func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	err := dec.Decode(v)
	if err == nil {
		if _, extra := dec.Token(); extra != io.EOF {
			err = errors.New("unexpected data after the JSON value")
		}
	}
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad JSON: " + err.Error()})
		return false
	}
	return true
}

func writeResult(w http.ResponseWriter, id string, replayed bool, err error) {
	if err != nil {
		writeError(w, err)
		return
	}
	status := http.StatusCreated
	if replayed {
		status = http.StatusOK
	}
	writeJSON(w, status, map[string]any{"id": id, "replayed": replayed})
}

func writeError(w http.ResponseWriter, err error) {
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
	}
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v) // an error here means the client has gone away
}
