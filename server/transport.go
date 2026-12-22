package server

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"time"

	"raft-ledger/raft"
)

const (
	peerTimeout = time.Second
	peerQueue   = 256
)

// transport sends Raft messages to the other nodes over HTTP. Each peer has its
// own queue and goroutine, so a slow or dead peer does not hold up the others.
type transport struct {
	id      int
	blocked func(from, to int) bool
	client  *http.Client
	queues  map[int]chan raft.Message
	quit    chan struct{}
	wg      sync.WaitGroup
}

func newTransport(id int, members map[int]string, blocked func(from, to int) bool) *transport {
	t := &transport{
		id:      id,
		blocked: blocked,
		client:  &http.Client{Timeout: peerTimeout, Transport: &http.Transport{MaxIdleConnsPerHost: 2}},
		queues:  make(map[int]chan raft.Message),
		quit:    make(chan struct{}),
	}
	for peer, addr := range members {
		if peer == id {
			continue
		}
		queue := make(chan raft.Message, peerQueue)
		t.queues[peer] = queue
		t.wg.Go(func() { t.run("http://"+addr+"/raft", queue) })
	}
	return t
}

// Send implements raft.Transport. If the queue is full, the message is lost.
// Raft sends again whatever matters.
func (t *transport) Send(m raft.Message) {
	select {
	case t.queues[m.To] <- m:
	default:
	}
}

func (t *transport) run(url string, queue <-chan raft.Message) {
	for {
		select {
		case <-t.quit:
			return
		case m := <-queue:
			if t.blocked != nil && t.blocked(m.From, m.To) {
				continue
			}
			t.post(url, m)
		}
	}
}

// post ignores errors: to Raft, a failed request is just a lost message.
func (t *transport) post(url string, m raft.Message) {
	body, err := json.Marshal(m)
	if err != nil {
		return
	}
	resp, err := t.client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return
	}
	io.Copy(io.Discard, resp.Body) // lets the connection be used again
	resp.Body.Close()
}

func (t *transport) stop() {
	close(t.quit)
	t.wg.Wait()
	t.client.CloseIdleConnections()
}
