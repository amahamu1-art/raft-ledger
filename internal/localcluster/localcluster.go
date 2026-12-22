// Package localcluster runs several nodes inside one process, for benchmarks
// and the dashboard. They use real disks and talk over real HTTP on localhost,
// but share one computer, so there is no real network delay between them.
package localcluster

import (
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"raft-ledger/raft"
	"raft-ledger/server"
)

// ErrNoSuchNode is returned for an ID that is not in the cluster.
var ErrNoSuchNode = errors.New("no such node")

// Cluster is safe for concurrent use.
type Cluster struct {
	dir      string
	maxBatch int
	members  map[int]string

	mu      sync.Mutex
	servers map[int]*server.Server // only the running ones

	linksMu sync.RWMutex // separate, because nodes ask about links while stopping
	cut     map[int]bool // nodes on the smaller side of a partition
}

// Start starts size nodes with IDs from 1 on free ports, keeping data in dir. A
// maxBatch of 0 means the default.
func Start(size int, dir string, maxBatch int) (*Cluster, error) {
	c := &Cluster{dir: dir, maxBatch: maxBatch, members: make(map[int]string), servers: make(map[int]*server.Server)}
	listeners := make(map[int]net.Listener)
	for id := 1; id <= size; id++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		listeners[id] = l
		c.members[id] = l.Addr().String()
	}
	for id := 1; id <= size; id++ {
		if err := c.start(id, listeners[id]); err != nil {
			c.Stop()
			return nil, err
		}
	}
	return c, nil
}

func (c *Cluster) start(id int, l net.Listener) error {
	s, err := server.Start(server.Config{
		ID: id, Members: c.members, Listener: l, MaxBatch: c.maxBatch, Blocked: c.blocked,
		DataDir: filepath.Join(c.dir, fmt.Sprintf("node%d", id)),
	})
	if err == nil {
		c.servers[id] = s
	}
	return err
}

func (c *Cluster) blocked(from, to int) bool {
	c.linksMu.RLock()
	defer c.linksMu.RUnlock()
	return c.cut[from] != c.cut[to]
}

// IDs returns all node IDs in order.
func (c *Cluster) IDs() []int {
	var ids []int
	for id := range c.members {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// Addrs returns the address of every node.
func (c *Cluster) Addrs() []string {
	var addrs []string
	for _, id := range c.IDs() {
		addrs = append(addrs, c.members[id])
	}
	return addrs
}

// Kill stops a node without any cleanup, as a crash of its process would. It
// does nothing if the node is already down.
func (c *Cluster) Kill(id int) error {
	if c.members[id] == "" {
		return ErrNoSuchNode
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if s := c.servers[id]; s != nil {
		s.Stop()
		delete(c.servers, id)
	}
	return nil
}

// Restart starts a node that is down. It recovers from its disk.
func (c *Cluster) Restart(id int) error {
	if c.members[id] == "" {
		return ErrNoSuchNode
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.servers[id] != nil {
		return nil
	}
	return c.start(id, nil)
}

// Partition cuts these nodes off from the others. They can still talk to each
// other, and clients can still reach everyone.
func (c *Cluster) Partition(ids []int) {
	cut := make(map[int]bool)
	for _, id := range ids {
		cut[id] = true
	}
	c.linksMu.Lock()
	defer c.linksMu.Unlock()
	c.cut = cut
}

// Heal ends a partition.
func (c *Cluster) Heal() { c.Partition(nil) }

// Node is the state of one node.
type Node struct {
	Up     bool `json:"up"`
	CutOff bool `json:"cut_off"`
	server.StatusReply
}

// Status returns the state of every node, in ID order.
func (c *Cluster) Status() []Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	var nodes []Node
	for _, id := range c.IDs() {
		n := Node{StatusReply: server.StatusReply{ID: id}}
		if s := c.servers[id]; s != nil {
			if st, err := s.Status(); err == nil {
				n.Up, n.StatusReply = true, st
			}
		}
		c.linksMu.RLock()
		n.CutOff = c.cut[id]
		c.linksMu.RUnlock()
		nodes = append(nodes, n)
	}
	return nodes
}

// Leader returns the running node that leads the latest term, or 0. During a
// partition an old leader may believe it still leads an earlier term.
func Leader(nodes []Node) int {
	leader, term := 0, uint64(0)
	for _, n := range nodes {
		if n.Up && n.Role == raft.Leader && n.Term > term {
			leader, term = n.ID, n.Term
		}
	}
	return leader
}

// WaitForLeader waits until every running node follows the same leader and has
// applied everything the leader had committed when it was asked.
func (c *Cluster) WaitForLeader(timeout time.Duration) (int, error) {
	for deadline := time.Now().Add(timeout); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		nodes := c.Status()
		leader := Leader(nodes)
		if leader == 0 {
			continue
		}
		target := nodes[leader-1].CommitIndex
		ready := true
		for _, n := range nodes {
			if n.Up && (n.Leader != leader || n.Applied < target) {
				ready = false
			}
		}
		if ready {
			return leader, nil
		}
	}
	return 0, errors.New("no leader in time")
}

// Stop stops every node.
func (c *Cluster) Stop() {
	for _, id := range c.IDs() {
		c.Kill(id)
	}
}
