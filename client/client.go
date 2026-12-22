// Package client talks to a cluster. It finds the leader and retries.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"

	"raft-ledger/ledger"
	"raft-ledger/server"
)

const (
	attemptTimeout = 4 * time.Second // a little more than the server's own
	retryDelay     = 10 * time.Millisecond
)

// Client is safe for concurrent use.
type Client struct {
	addrs []string
	http  *http.Client

	mu      sync.Mutex
	target  string // where the next request goes
	suspect string // the last node that failed to answer
}

// New returns a client for the nodes at these addresses. It keeps up to
// connections idle connections per node.
func New(addrs []string, connections int) *Client {
	return &Client{
		addrs:  slices.Clone(addrs),
		target: addrs[0],
		http: &http.Client{
			Timeout:   attemptTimeout,
			Transport: &http.Transport{MaxIdleConnsPerHost: connections},
			// Redirects are handled here, to remember who the leader is.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// StatusError is a final answer from the cluster, such as a refused overdraft.
type StatusError struct {
	Status  int
	Message string
}

func (e *StatusError) Error() string { return fmt.Sprintf("HTTP %d: %s", e.Status, e.Message) }

// CreateAccount creates an account.
func (c *Client) CreateAccount(ctx context.Context, a ledger.Account) (replayed bool, err error) {
	var reply server.WriteReply
	err = c.do(ctx, "POST", "/accounts", a, &reply)
	return reply.Replayed, err
}

// Post posts a transaction. It keeps sending it, with the same ID, until it gets
// a final answer or ctx ends. The ID makes sure that it is applied only once.
func (c *Client) Post(ctx context.Context, tx ledger.Transaction) (replayed bool, err error) {
	var reply server.WriteReply
	err = c.do(ctx, "POST", "/transactions", tx, &reply)
	return reply.Replayed, err
}

// Balance returns an account's balance.
func (c *Client) Balance(ctx context.Context, id string) (int64, error) {
	var reply server.AccountReply
	err := c.do(ctx, "GET", "/accounts/"+url.PathEscape(id), nil, &reply)
	return reply.Balance, err
}

func (c *Client) do(ctx context.Context, method, path string, body, reply any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	for {
		c.mu.Lock()
		target := c.target
		c.mu.Unlock()
		leader, final, err := c.attempt(ctx, method, "http://"+target+path, data, reply)
		if final {
			return err
		}
		if c.moveOn(target, leader) {
			continue
		}
		select {
		case <-time.After(retryDelay):
		case <-ctx.Done():
			return fmt.Errorf("no final answer, the outcome is unknown: %w (last error: %v)", ctx.Err(), err)
		}
	}
}

// moveOn picks the next target after a node gave no final answer: the leader it
// named, if any, or else the next node. It does nothing if another goroutine has
// already moved away from that node.
//
// A named leader is not followed if it is the node that failed last. In a
// partition, an old leader and its followers would otherwise send the client
// back and forth between them, and it would never reach the working side.
func (c *Client) moveOn(from, leader string) (followed bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.target != from {
		return false
	}
	if leader != "" && leader != c.suspect {
		c.target = leader
		return true
	}
	if leader == "" {
		c.suspect = from
	}
	c.target = c.addrs[(slices.Index(c.addrs, from)+1)%len(c.addrs)]
	return false
}

// attempt sends a request once. final means that trying again is pointless.
func (c *Client) attempt(ctx context.Context, method, url string, body []byte, reply any) (leader string, final bool, err error) {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return "", true, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return "", false, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", false, err
	}
	if resp.StatusCode < 300 {
		return "", true, json.Unmarshal(data, reply)
	}
	var e server.ErrorReply
	if err := json.Unmarshal(data, &e); err != nil {
		e.Error = string(data)
	}
	statusErr := &StatusError{Status: resp.StatusCode, Message: e.Error}
	switch resp.StatusCode {
	case http.StatusTemporaryRedirect:
		return e.Leader, false, statusErr
	case http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return "", false, statusErr
	}
	return "", true, statusErr
}
