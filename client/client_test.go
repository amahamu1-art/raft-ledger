package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"raft-ledger/ledger"
	"raft-ledger/server"
)

// fakeNode answers every request in the same way.
func fakeNode(t *testing.T, status int, reply any) (addr string) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(reply)
	}))
	t.Cleanup(s.Close)
	return strings.TrimPrefix(s.URL, "http://")
}

func TestClientEscapesFromCutOffLeader(t *testing.T) {
	// The old leader can no longer commit, and its follower still believes in it.
	oldLeader := fakeNode(t, http.StatusGatewayTimeout, server.ErrorReply{Error: "timed out"})
	oldFollower := fakeNode(t, http.StatusTemporaryRedirect, server.ErrorReply{Leader: oldLeader})
	newLeader := fakeNode(t, http.StatusCreated, server.WriteReply{ID: "a"})
	newFollower := fakeNode(t, http.StatusTemporaryRedirect, server.ErrorReply{Leader: newLeader})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := New([]string{oldLeader, oldFollower, newFollower, newLeader}, 1)
	if _, err := c.CreateAccount(ctx, ledger.Account{ID: "a"}); err != nil {
		t.Fatal(err)
	}
	if c.target != newLeader {
		t.Error("the client did not remember the new leader")
	}
}

func TestClientDoesNotRetryRefusals(t *testing.T) {
	c := New([]string{fakeNode(t, http.StatusUnprocessableEntity, server.ErrorReply{Error: "insufficient funds"})}, 1)
	_, err := c.Post(context.Background(), ledger.Transaction{})
	var refused *StatusError
	if !errors.As(err, &refused) || refused.Status != http.StatusUnprocessableEntity {
		t.Errorf("error = %v, want HTTP 422", err)
	}
}
