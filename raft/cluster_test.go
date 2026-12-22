package raft

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"raft-ledger/internal/simdisk"
)

const (
	testHeartbeat = 50 * time.Millisecond
	testElection  = 300 * time.Millisecond
	step          = time.Millisecond
)

type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time { return c.now }

type delivery struct {
	at time.Time
	m  Message
}

// cluster runs whole nodes on a simulated clock, network and disk. Everything
// happens in one goroutine and all randomness comes from one seed, so a run
// with the same seed is always the same.
//
// It checks two safety rules on every message sent, in every test: no term has
// two leaders, and no node votes for two candidates in one term.
type cluster struct {
	t        *testing.T
	rand     *rand.Rand
	clock    *fakeClock
	members  []int
	nodes    map[int]*Node // nil while a node is down
	disks    map[int]*simdisk.Disk
	inFlight []delivery
	blocked  map[[2]int]bool // from, to
	dropRate float64

	leaders  map[uint64]int    // term -> its leader
	votes    map[[2]uint64]int // term, voter -> candidate
	lastTerm map[int]uint64    // the highest term each node has sent
}

func newCluster(t *testing.T, size int, seed uint64) *cluster {
	c := &cluster{
		t:        t,
		rand:     rand.New(rand.NewPCG(seed, 0)),
		clock:    &fakeClock{now: time.Unix(0, 0)},
		nodes:    make(map[int]*Node),
		disks:    make(map[int]*simdisk.Disk),
		blocked:  make(map[[2]int]bool),
		leaders:  make(map[uint64]int),
		votes:    make(map[[2]uint64]int),
		lastTerm: make(map[int]uint64),
	}
	for id := 1; id <= size; id++ {
		c.members = append(c.members, id)
	}
	for _, id := range c.members {
		c.disks[id] = simdisk.New()
		c.start(id)
	}
	return c
}

func (c *cluster) start(id int) {
	c.t.Helper()
	storage, err := OpenFileStorage(c.disks[id], "data/raft")
	if err != nil {
		c.t.Fatal(err)
	}
	node, err := NewNode(Config{
		ID: id, Members: c.members,
		Storage: storage, Transport: c, Clock: c.clock,
		Rand:              rand.New(rand.NewPCG(c.rand.Uint64(), 0)),
		HeartbeatInterval: testHeartbeat, ElectionTimeout: testElection,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	if node.state.Term < c.lastTerm[id] {
		c.t.Fatalf("node %d used term %d, then restarted in term %d", id, c.lastTerm[id], node.state.Term)
	}
	c.nodes[id] = node
}

// kill stops a node at once. Whatever it had not fsynced is lost.
func (c *cluster) kill(id int) {
	c.nodes[id] = nil
	damages := []simdisk.Damage{simdisk.LoseAll, simdisk.KeepHalf, simdisk.KeepEnd, simdisk.KeepAll}
	c.disks[id].Restart(damages[c.rand.IntN(len(damages))])
}

// Send implements Transport. It is where the safety rules are checked, because
// what a node tells others is what counts.
func (c *cluster) Send(m Message) {
	c.lastTerm[m.From] = max(c.lastTerm[m.From], m.Term)
	switch {
	case m.Type == AppendEntries:
		if old, ok := c.leaders[m.Term]; ok && old != m.From {
			c.t.Fatalf("term %d has two leaders: %d and %d", m.Term, old, m.From)
		}
		c.leaders[m.Term] = m.From
	case m.Type == RequestVote:
		c.recordVote(m.Term, m.From, m.From) // a candidate votes for itself
	case m.Type == RequestVoteReply && m.Granted:
		c.recordVote(m.Term, m.From, m.To)
	}
	if c.rand.Float64() >= c.dropRate {
		delay := time.Duration(1+c.rand.IntN(10)) * time.Millisecond
		c.inFlight = append(c.inFlight, delivery{c.clock.now.Add(delay), m})
	}
}

func (c *cluster) recordVote(term uint64, voter, candidate int) {
	key := [2]uint64{term, uint64(voter)}
	if old, ok := c.votes[key]; ok && old != candidate {
		c.t.Fatalf("node %d voted for both %d and %d in term %d", voter, old, candidate, term)
	}
	c.votes[key] = candidate
}

// advance moves time forward by one step.
func (c *cluster) advance() {
	c.clock.now = c.clock.now.Add(step)
	var due, later []delivery
	for _, d := range c.inFlight {
		if d.at.After(c.clock.now) {
			later = append(later, d)
		} else {
			due = append(due, d)
		}
	}
	c.inFlight = later
	for _, d := range due {
		if c.blocked[[2]int{d.m.From, d.m.To}] {
			continue
		}
		c.act(d.m.To, func(n *Node) error { return n.Step(d.m) })
	}
	for _, id := range c.members {
		c.act(id, (*Node).Tick)
	}
}

// act runs one node. A node that fails because its disk crashed goes down.
func (c *cluster) act(id int, f func(*Node) error) {
	if c.nodes[id] == nil {
		return
	}
	if err := f(c.nodes[id]); err != nil {
		if !c.disks[id].Crashed() {
			c.t.Fatalf("node %d: %v", id, err)
		}
		c.kill(id)
	}
}

func (c *cluster) run(d time.Duration) {
	for end := c.clock.now.Add(d); c.clock.now.Before(end); {
		c.advance()
	}
}

// partition splits the network. Nodes in different groups cannot communicate.
func (c *cluster) partition(groups ...[]int) {
	side := make(map[int]int)
	for i, group := range groups {
		for _, id := range group {
			side[id] = i
		}
	}
	for _, a := range c.members {
		for _, b := range c.members {
			c.blocked[[2]int{a, b}] = side[a] != side[b]
		}
	}
}

func (c *cluster) heal() { clear(c.blocked) }

func (c *cluster) without(removed ...int) (rest []int) {
	gone := make(map[int]bool)
	for _, id := range removed {
		gone[id] = true
	}
	for _, id := range c.members {
		if !gone[id] {
			rest = append(rest, id)
		}
	}
	return rest
}

// agreedLeader returns the one leader that all the given nodes follow, or 0.
func (c *cluster) agreedLeader(ids []int) int {
	first := c.nodes[ids[0]].Status()
	leaders := 0
	for _, id := range ids {
		s := c.nodes[id].Status()
		if s.Term != first.Term || s.Leader == 0 || s.Leader != first.Leader {
			return 0
		}
		if s.Role == Leader {
			leaders++
		}
	}
	if leaders != 1 {
		return 0
	}
	return first.Leader
}

// waitForLeader runs until the given nodes agree on one of them as leader. The
// deadline is in simulated time, so a slow computer cannot cause a failure.
func (c *cluster) waitForLeader(ids []int) int {
	c.t.Helper()
	for end := c.clock.now.Add(30 * time.Second); c.clock.now.Before(end); {
		c.advance()
		if leader := c.agreedLeader(ids); leader != 0 {
			return leader
		}
	}
	for _, id := range ids {
		c.t.Logf("%+v", c.nodes[id].Status())
	}
	c.t.Fatal("no agreed leader after 30 simulated seconds")
	return 0
}

// forEachCluster runs a test with 3 and 5 nodes and several seeds.
func forEachCluster(t *testing.T, seeds int, test func(t *testing.T, c *cluster)) {
	for _, size := range []int{3, 5} {
		for seed := range seeds {
			t.Run(fmt.Sprintf("nodes=%d/seed=%d", size, seed), func(t *testing.T) {
				t.Parallel()
				test(t, newCluster(t, size, uint64(seed)))
			})
		}
	}
}

func TestOneLeaderIsElectedAndStays(t *testing.T) {
	forEachCluster(t, 10, func(t *testing.T, c *cluster) {
		leader := c.waitForLeader(c.members)
		term := c.nodes[leader].Status().Term
		c.run(10 * time.Second)
		if got := c.agreedLeader(c.members); got != leader || c.nodes[leader].Status().Term != term {
			t.Errorf("leadership changed for no reason: %+v", c.nodes[leader].Status())
		}
	})
}

func TestNewLeaderTakesOverAndOldOneStepsDown(t *testing.T) {
	forEachCluster(t, 10, func(t *testing.T, c *cluster) {
		old := c.waitForLeader(c.members)
		oldTerm := c.nodes[old].Status().Term
		rest := c.without(old)
		c.partition(rest, []int{old})
		c.waitForLeader(rest)

		// Cut off, the old leader has no way to know that it was replaced.
		if s := c.nodes[old].Status(); s.Role != Leader || s.Term != oldTerm {
			t.Fatalf("old leader = %+v, want still leader of term %d", s, oldTerm)
		}
		c.heal()
		c.waitForLeader(c.members)
		if s := c.nodes[old].Status(); s.Term <= oldTerm {
			t.Errorf("old leader = %+v, want a later term than %d", s, oldTerm)
		}
	})
}

func TestNoLeaderWithoutMajority(t *testing.T) {
	forEachCluster(t, 10, func(t *testing.T, c *cluster) {
		minority := len(c.members) / 2
		c.partition(c.members[:minority], c.members[minority:2*minority], c.members[2*minority:])
		c.run(20 * time.Second)
		if len(c.leaders) != 0 {
			t.Fatalf("leaders were elected without a majority: %v", c.leaders)
		}
		c.heal()
		c.waitForLeader(c.members)
	})
}

func TestMinorityCrash(t *testing.T) {
	forEachCluster(t, 5, func(t *testing.T, c *cluster) {
		// Keep killing the leader until only a bare majority is left.
		alive := c.members
		for range len(c.members) / 2 {
			leader := c.waitForLeader(alive)
			c.kill(leader)
			alive = remove(alive, leader)
		}
		last := c.waitForLeader(alive)

		// One more and nobody can win.
		c.kill(last)
		elections := len(c.leaders)
		c.run(10 * time.Second)
		if len(c.leaders) != elections {
			t.Fatal("a leader was elected without a majority")
		}
		for _, id := range c.members {
			if c.nodes[id] == nil {
				c.start(id)
			}
		}
		c.waitForLeader(c.members)
	})
}

func remove(ids []int, gone int) (rest []int) {
	for _, id := range ids {
		if id != gone {
			rest = append(rest, id)
		}
	}
	return rest
}

// Random crashes, including in the middle of a disk write, together with
// partitions and lost messages. The cluster checks safety throughout. At the
// end everything is repaired and a leader must appear.
func TestRandomFaults(t *testing.T) {
	forEachCluster(t, 40, func(t *testing.T, c *cluster) {
		c.dropRate = 0.1
		for range 150 {
			id := c.members[c.rand.IntN(len(c.members))]
			switch c.rand.IntN(5) {
			case 0:
				if c.nodes[id] != nil {
					c.kill(id)
				}
			case 1:
				// Crash during one of the node's next disk operations.
				if c.nodes[id] != nil {
					c.disks[id].CrashAt(c.disks[id].Ops() + 1 + c.rand.IntN(4))
				}
			case 2:
				for _, id := range c.members {
					if c.nodes[id] == nil {
						c.start(id)
					}
				}
			case 3:
				var groups [2][]int
				for _, id := range c.members {
					g := c.rand.IntN(2)
					groups[g] = append(groups[g], id)
				}
				c.partition(groups[0], groups[1])
			case 4:
				c.heal()
			}
			c.run(time.Duration(c.rand.IntN(400)) * time.Millisecond)
		}

		c.dropRate = 0
		c.heal()
		for _, id := range c.members {
			c.disks[id].CrashAt(0)
			if c.nodes[id] == nil {
				c.start(id)
			}
		}
		c.waitForLeader(c.members)
		if len(c.leaders) < 2 {
			t.Errorf("only %d terms had a leader, so this run tested little", len(c.leaders))
		}
	})
}
