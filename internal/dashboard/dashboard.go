// Package dashboard holds the web page that shows a cluster, and the logic
// behind it. The page is the same for a real cluster (cmd/cluster) and for the
// simulated one that runs in the browser (cmd/webdemo).
package dashboard

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Page is the web page.
//
//go:embed index.html
var Page []byte

const (
	// SampleInterval is how often Sample should be called.
	SampleInterval = 200 * time.Millisecond

	historyLength = 300 // samples: one minute
	eventCount    = 30
)

// Errors that the user can cause.
var (
	ErrNoSuchNode = errors.New("no such node")
	ErrNoLeader   = errors.New("there is no leader to cut off right now")
)

// Node is the state of one node.
type Node struct {
	ID            int    `json:"id"`
	Up            bool   `json:"up"`
	CutOff        bool   `json:"cut_off"`
	Role          string `json:"role"`
	Term          uint64 `json:"term"`
	Leader        int    `json:"leader"`
	CommitIndex   uint64 `json:"commit_index"`
	Applied       uint64 `json:"applied"`
	CustomerTotal int64  `json:"customer_total"`
}

// Cluster is what the dashboard shows and controls. IDs count up from 1.
type Cluster interface {
	Nodes() []Node // in ID order
	Kill(id int) error
	Restart(id int) error
	Partition(ids []int) // cuts these nodes off from the others
	Heal()
}

// Snapshot is what the page shows.
type Snapshot struct {
	Now       int64    `json:"now"` // Unix milliseconds, like all times here
	Nodes     []Node   `json:"nodes"`
	Leader    int      `json:"leader"`
	Total     int64    `json:"total"`    // money held by customers
	Expected  int64    `json:"expected"` // what it must be
	Transfers int64    `json:"transfers"`
	Rate      []Sample `json:"rate"`
	Events    []Event  `json:"events"`
}

// Sample is one point of the chart.
type Sample struct {
	At        int64   `json:"at"`
	PerSecond float64 `json:"v"`
}

// Event is one line of the history.
type Event struct {
	At   int64  `json:"at"`
	Kind string `json:"kind"` // fault, repair or leader
	Text string `json:"text"`
}

// Dashboard watches and controls one cluster. It is safe for concurrent use if
// the cluster is.
type Dashboard struct {
	cluster Cluster
	now     func() time.Time

	transfers atomic.Int64

	mu     sync.Mutex
	latest Snapshot
	counts []int64 // transfers at recent samples, to work out the rate
}

// New returns a dashboard. expected is the money that the customers must hold.
func New(c Cluster, expected int64, now func() time.Time) *Dashboard {
	return &Dashboard{cluster: c, now: now, latest: Snapshot{Expected: expected}}
}

// CountTransfer records a successful transfer.
func (d *Dashboard) CountTransfer() { d.transfers.Add(1) }

func (d *Dashboard) addEvent(kind, format string, args ...any) {
	d.mu.Lock()
	defer d.mu.Unlock()
	events := append(d.latest.Events, Event{d.now().UnixMilli(), kind, fmt.Sprintf(format, args...)})
	d.latest.Events = events[max(0, len(events)-eventCount):]
}

// leaderOf returns the running node that leads the latest term, or 0. During a
// partition an old leader may believe it still leads an earlier term.
func leaderOf(nodes []Node) int {
	leader, term := 0, uint64(0)
	for _, n := range nodes {
		if n.Up && n.Role == "leader" && n.Term > term {
			leader, term = n.ID, n.Term
		}
	}
	return leader
}

// Sample looks at the cluster and updates the snapshot.
func (d *Dashboard) Sample() {
	// Count first. The nodes are then at least as far along as the count says.
	transfers := d.transfers.Load()
	nodes := d.cluster.Nodes()
	leader := leaderOf(nodes)
	now := d.now().UnixMilli()

	d.mu.Lock()
	s := &d.latest
	newLeader := leader != 0 && leader != s.Leader
	s.Now, s.Nodes, s.Transfers = now, nodes, transfers
	if leader != 0 {
		s.Leader = leader
	}
	// Show the total of whichever node has applied the most.
	best := Node{}
	for _, n := range nodes {
		if n.Up && n.Applied >= best.Applied {
			best = n
		}
	}
	if best.Up { // if every node is down, keep the last known total
		s.Total = best.CustomerTotal
	}

	// The rate over the last second.
	const window = int(time.Second / SampleInterval)
	d.counts = append(d.counts, s.Transfers)
	if len(d.counts) > window+1 {
		d.counts = d.counts[1:]
	}
	rate := float64(d.counts[len(d.counts)-1] - d.counts[0])
	history := append(s.Rate, Sample{now, rate})
	s.Rate = history[max(0, len(history)-historyLength):]
	d.mu.Unlock()

	if newLeader {
		d.addEvent("leader", "Node %d was elected leader for term %d", leader, nodes[leader-1].Term)
	}
}

// JSON returns the latest snapshot for the page.
func (d *Dashboard) JSON() ([]byte, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return json.Marshal(d.latest)
}

func (d *Dashboard) checkID(id int) error {
	if id < 1 || id > len(d.cluster.Nodes()) {
		return ErrNoSuchNode
	}
	return nil
}

// Kill stops a node without warning.
func (d *Dashboard) Kill(id int) error {
	if err := d.checkID(id); err != nil {
		return err
	}
	d.addEvent("fault", "Node %d was killed", id)
	return d.cluster.Kill(id)
}

// Restart starts a node that is down.
func (d *Dashboard) Restart(id int) error {
	if err := d.checkID(id); err != nil {
		return err
	}
	d.addEvent("repair", "Node %d was restarted", id)
	return d.cluster.Restart(id)
}

// CutOffLeader cuts off the leader together with one follower, so that the
// other nodes have to elect a new leader.
func (d *Dashboard) CutOffLeader() error {
	nodes := d.cluster.Nodes()
	leader := leaderOf(nodes)
	if leader == 0 {
		return ErrNoLeader
	}
	other := leader%len(nodes) + 1
	d.cluster.Partition([]int{leader, other})
	d.addEvent("fault", "Nodes %d and %d were cut off from the other three", leader, other)
	return nil
}

// Heal ends the partition.
func (d *Dashboard) Heal() {
	d.cluster.Heal()
	d.addEvent("repair", "The network was healed")
}

// Do runs the action that belongs to a path, such as "/nodes/3/kill". The paths
// are the same as those of cmd/cluster.
func (d *Dashboard) Do(path string) error {
	switch path {
	case "/partition":
		return d.CutOffLeader()
	case "/heal":
		d.Heal()
		return nil
	}
	parts := strings.Split(path, "/") // "", "nodes", the ID, the action
	if len(parts) == 4 && parts[0] == "" && parts[1] == "nodes" {
		id, err := strconv.Atoi(parts[2])
		if err != nil {
			return ErrNoSuchNode
		}
		switch parts[3] {
		case "kill":
			return d.Kill(id)
		case "restart":
			return d.Restart(id)
		}
	}
	return fmt.Errorf("unknown action %q", path)
}
