package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"raft-ledger/internal/localcluster"
)

//go:embed index.html
var page []byte

const (
	sampleInterval = 200 * time.Millisecond
	historyLength  = 300 // samples: one minute
	eventCount     = 30
)

// snapshot is what the page shows. It is sent a few times per second.
type snapshot struct {
	Now       int64               `json:"now"` // Unix milliseconds, like all times here
	Nodes     []localcluster.Node `json:"nodes"`
	Leader    int                 `json:"leader"`
	Total     int64               `json:"total"`    // money held by customers
	Expected  int64               `json:"expected"` // what it must be
	Transfers int64               `json:"transfers"`
	Rate      []sample            `json:"rate"`
	Events    []event             `json:"events"`
}

type sample struct {
	At        int64   `json:"at"`
	PerSecond float64 `json:"v"`
}

type event struct {
	At   int64  `json:"at"`
	Kind string `json:"kind"` // fault, repair or leader
	Text string `json:"text"`
}

type dashboard struct {
	cluster   *localcluster.Cluster
	transfers atomic.Int64

	mu     sync.Mutex
	latest snapshot
	counts []int64 // transfers at recent samples, to work out the rate
}

func newDashboard(c *localcluster.Cluster) *dashboard { return &dashboard{cluster: c} }

func (d *dashboard) countTransfer() { d.transfers.Add(1) }

func (d *dashboard) addEvent(kind, format string, args ...any) {
	d.mu.Lock()
	defer d.mu.Unlock()
	events := append(d.latest.Events, event{time.Now().UnixMilli(), kind, fmt.Sprintf(format, args...)})
	d.latest.Events = events[max(0, len(events)-eventCount):]
}

// watch takes samples until ctx ends.
func (d *dashboard) watch(ctx context.Context) {
	ticker := time.NewTicker(sampleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.sample()
		}
	}
}

func (d *dashboard) sample() {
	nodes := d.cluster.Status()
	leader := localcluster.Leader(nodes)
	now := time.Now().UnixMilli()

	d.mu.Lock()
	s := &d.latest
	newLeader := leader != 0 && leader != s.Leader
	s.Now, s.Nodes, s.Expected = now, nodes, customers*startBalance
	s.Transfers = d.transfers.Load()
	if leader != 0 {
		s.Leader = leader
	}
	// Show the total of whichever node has applied the most.
	best := localcluster.Node{}
	for _, n := range nodes {
		if n.Up && n.Applied >= best.Applied {
			best = n
		}
	}
	s.Total = best.CustomerTotal

	// The rate over the last second.
	const window = int(time.Second / sampleInterval)
	d.counts = append(d.counts, s.Transfers)
	if len(d.counts) > window+1 {
		d.counts = d.counts[1:]
	}
	rate := float64(d.counts[len(d.counts)-1] - d.counts[0])
	history := append(s.Rate, sample{now, rate})
	s.Rate = history[max(0, len(history)-historyLength):]
	d.mu.Unlock()

	if newLeader {
		d.addEvent("leader", "Node %d was elected leader for term %d", leader, nodes[leader-1].Term)
	}
}

func (d *dashboard) snapshot() ([]byte, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return json.Marshal(d.latest)
}

func (d *dashboard) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(page)
	})
	mux.HandleFunc("GET /events", d.stream)
	mux.HandleFunc("POST /nodes/{id}/kill", d.nodeAction(func(id int) error {
		d.addEvent("fault", "Node %d was killed", id)
		return d.cluster.Kill(id)
	}))
	mux.HandleFunc("POST /nodes/{id}/restart", d.nodeAction(func(id int) error {
		d.addEvent("repair", "Node %d was restarted", id)
		return d.cluster.Restart(id)
	}))
	mux.HandleFunc("POST /partition", d.partition)
	mux.HandleFunc("POST /heal", func(w http.ResponseWriter, r *http.Request) {
		d.cluster.Heal()
		d.addEvent("repair", "The network was healed")
		w.WriteHeader(http.StatusNoContent)
	})
	// Any website open in the same browser could try to press these buttons.
	return localOnly(http.NewCrossOriginProtection().Handler(mux))
}

// localOnly refuses requests that reached this server under another name, which
// is how a website could get around the browser's same-origin rule.
func localOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil {
			host = r.Host
		}
		if host != "localhost" && host != "127.0.0.1" {
			http.Error(w, "only for localhost", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (d *dashboard) nodeAction(action func(id int) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil || id < 1 || id > nodeCount {
			http.Error(w, localcluster.ErrNoSuchNode.Error(), http.StatusNotFound)
			return
		}
		if err := action(id); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

// partition cuts off the leader together with one follower, so that the other
// three have to elect a new leader.
func (d *dashboard) partition(w http.ResponseWriter, r *http.Request) {
	leader := localcluster.Leader(d.cluster.Status())
	if leader == 0 {
		http.Error(w, "there is no leader to cut off right now", http.StatusConflict)
		return
	}
	other := leader%nodeCount + 1
	d.cluster.Partition([]int{leader, other})
	d.addEvent("fault", "Nodes %d and %d were cut off from the other three", leader, other)
	w.WriteHeader(http.StatusNoContent)
}

// stream sends snapshots as server-sent events until the page is closed.
func (d *dashboard) stream(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	out := http.NewResponseController(w)
	ticker := time.NewTicker(sampleInterval)
	defer ticker.Stop()
	for {
		data, err := d.snapshot()
		if err != nil {
			return
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
			return
		}
		if err := out.Flush(); err != nil {
			return
		}
		select {
		case <-ticker.C:
		case <-r.Context().Done():
			return
		}
	}
}
