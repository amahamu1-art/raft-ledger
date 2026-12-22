package raft

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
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
// It checks these safety rules all the time, in every test:
//   - no term has two leaders
//   - no node votes for two candidates in one term
//   - every node applies the same entries at the same indexes, without gaps
//   - every new leader has all entries that were ever committed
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
	dupRate  float64
	rewrite  func(Message) Message // if set, changes messages on their way

	leaders  map[uint64]int    // term -> its leader
	votes    map[[2]uint64]int // term, voter -> candidate
	lastTerm map[int]uint64    // the highest term each node has sent

	committed []Entry     // every entry that any node has applied
	applied   map[int]int // how many entries each node has applied since it started
	proposals int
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
		applied:  make(map[int]int),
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
	c.applied[id] = 0
	node, err := NewNode(Config{
		ID: id, Members: c.members,
		Storage: storage, Transport: c, Clock: c.clock,
		Rand:              rand.New(rand.NewPCG(c.rand.Uint64(), 0)),
		HeartbeatInterval: testHeartbeat, ElectionTimeout: testElection,
		Apply: func(index uint64, e Entry) { c.apply(id, index, e) },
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

func sameEntry(a, b Entry) bool {
	return a.Term == b.Term && bytes.Equal(a.Command, b.Command)
}

// sameLog treats a nil log and an empty one as the same.
func sameLog(a, b []Entry) bool { return slices.EqualFunc(a, b, sameEntry) }

// apply checks one entry that a node says is committed.
func (c *cluster) apply(id int, index uint64, e Entry) {
	c.applied[id]++
	if index != uint64(c.applied[id]) {
		c.t.Fatalf("node %d applied index %d, want %d", id, index, c.applied[id])
	}
	if index > uint64(len(c.committed)) {
		c.committed = append(c.committed, e)
	}
	if want := c.committed[index-1]; !sameEntry(e, want) {
		c.t.Fatalf("node %d applied %+v at index %d, but another node applied %+v", id, e, index, want)
	}
}

// checkLeaderLog checks that a new leader has every committed entry.
func (c *cluster) checkLeaderLog(id int) {
	log := c.nodes[id].log
	if len(log) < len(c.committed) || !sameLog(log[:len(c.committed)], c.committed) {
		c.t.Fatalf("node %d became leader without all %d committed entries", id, len(c.committed))
	}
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
		if _, ok := c.leaders[m.Term]; !ok {
			c.leaders[m.Term] = m.From
			c.checkLeaderLog(m.From)
		}
	case m.Type == RequestVote:
		c.recordVote(m.Term, m.From, m.From) // a candidate votes for itself
	case m.Type == RequestVoteReply && m.Granted:
		c.recordVote(m.Term, m.From, m.To)
	}
	if c.rewrite != nil {
		m = c.rewrite(m)
	}
	if c.rand.Float64() < c.dropRate {
		return
	}
	copies := 1
	if c.rand.Float64() < c.dupRate {
		copies = 2
	}
	for range copies {
		// Random delays also change the order of messages.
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

// propose gives a new, unique command to a node. It reports whether the node
// took it, which only a node that believes it is the leader does.
func (c *cluster) propose(id int) bool {
	ok := false
	c.proposals++
	command := fmt.Appendf(nil, "command %d", c.proposals)
	c.act(id, func(n *Node) error {
		_, _, err := n.Propose(command)
		ok = err == nil
		if errors.Is(err, ErrNotLeader) {
			return nil
		}
		return err
	})
	return ok
}

// mustPropose proposes n commands to a node that must be the leader.
func (c *cluster) mustPropose(id, n int) {
	c.t.Helper()
	for range n {
		if !c.propose(id) {
			c.t.Fatalf("node %d did not accept a command", id)
		}
	}
}

// campaign makes a node start an election now.
func (c *cluster) campaign(id int) {
	c.nodes[id].deadline = c.clock.now
	c.act(id, (*Node).Tick)
}

// waitForAgreement runs until the given nodes have identical logs and have
// applied all of them.
func (c *cluster) waitForAgreement(ids []int) {
	c.t.Helper()
	agreed := func() bool {
		leader := c.agreedLeader(ids)
		if leader == 0 {
			return false
		}
		log := c.nodes[leader].log
		for _, id := range ids {
			if c.applied[id] != len(log) || !sameLog(c.nodes[id].log, log) {
				return false
			}
		}
		return true
	}
	for end := c.clock.now.Add(30 * time.Second); !agreed(); {
		if !c.clock.now.Before(end) {
			for _, id := range ids {
				c.t.Logf("%+v", c.nodes[id].Status())
			}
			c.t.Fatal("logs still differ after 30 simulated seconds")
		}
		c.advance()
	}
}

// checkDisks checks that every node would restart with the log it has now.
func (c *cluster) checkDisks() {
	c.t.Helper()
	for _, id := range c.members {
		c.disks[id].Restart(simdisk.LoseAll)
		storage, err := OpenFileStorage(c.disks[id], "data/raft")
		if err != nil {
			c.t.Fatal(err)
		}
		state, log := storage.Load()
		if n := c.nodes[id]; state != n.state || !sameLog(log, n.log) {
			c.t.Fatalf("node %d has a different state on disk", id)
		}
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

func TestCommitsWithMinorityDownButNotMajority(t *testing.T) {
	forEachCluster(t, 5, func(t *testing.T, c *cluster) {
		leader := c.waitForLeader(c.members)
		alive := c.members
		for range len(c.members) / 2 {
			down := c.without(leader)[len(alive)-2]
			c.kill(down)
			alive = remove(alive, down)
		}
		c.mustPropose(leader, 10)
		c.waitForAgreement(alive)
		if len(c.committed) < 10 {
			t.Fatalf("%d entries committed, want at least 10", len(c.committed))
		}

		// One more node down leaves no majority.
		down := remove(alive, leader)[0]
		c.kill(down)
		before := len(c.committed)
		c.mustPropose(leader, 10)
		c.run(10 * time.Second)
		if len(c.committed) != before {
			t.Fatal("entries were committed without a majority")
		}

		for _, id := range c.members {
			if c.nodes[id] == nil {
				c.start(id)
			}
		}
		c.waitForAgreement(c.members)
		c.checkDisks()
	})
}

func TestDivergedLogsConverge(t *testing.T) {
	forEachCluster(t, 10, func(t *testing.T, c *cluster) {
		old := c.waitForLeader(c.members)
		c.mustPropose(old, 5)
		c.waitForAgreement(c.members)
		common := len(c.committed)

		// Both sides get new entries, but only the majority can commit.
		rest := c.without(old)
		c.partition(rest, []int{old})
		c.mustPropose(old, 200)
		leader := c.waitForLeader(rest)
		c.mustPropose(leader, 100)
		c.waitForAgreement(rest)
		if c.applied[old] > common {
			t.Fatal("the cut-off leader committed entries by itself")
		}

		c.heal()
		c.waitForAgreement(c.members)
		if got := c.nodes[old].Status().LastIndex; got >= uint64(common+200) {
			t.Errorf("the old leader still has %d entries", got)
		}
		c.checkDisks()
	})
}

// startWithLogs stops all nodes and restarts them with the given state on disk.
func (c *cluster) startWithLogs(term uint64, votedFor map[int]int, terms map[int][]uint64) {
	c.t.Helper()
	for _, id := range c.members {
		c.disks[id] = simdisk.New()
		storage, err := OpenFileStorage(c.disks[id], "data/raft")
		if err != nil {
			c.t.Fatal(err)
		}
		u := Update{State: State{Term: term, VotedFor: votedFor[id]}, From: 1}
		for i, term := range terms[id] {
			u.Entries = append(u.Entries, Entry{Term: term, Command: fmt.Appendf(nil, "index %d term %d", i+1, term)})
		}
		if err := storage.Save(u); err != nil {
			c.t.Fatal(err)
		}
		c.start(id)
	}
}

// Figure 8 of the paper. Node 1 led term 2 and copied its entry at index 2 only
// to node 2. Node 5 then led term 3 and wrote a different entry at index 2. Now
// node 1 leads term 4 and copies its old entry to node 3, so a majority has it.
func TestFigure8(t *testing.T) {
	setup := func(t *testing.T) *cluster {
		c := newCluster(t, 5, 1)
		c.startWithLogs(3, map[int]int{3: 5, 4: 5, 5: 5}, map[int][]uint64{
			1: {1, 2}, 2: {1, 2}, 3: {1}, 4: {1}, 5: {1, 3},
		})
		c.partition([]int{1, 2, 3}, []int{4, 5})
		return c
	}
	const settle = 40 * time.Millisecond // enough for a round trip or two, too short for a timeout

	t.Run("d: the old entry is replaced", func(t *testing.T) {
		c := setup(t)
		// The no-op of term 4 never gets through; the entry of term 2 does.
		c.rewrite = func(m Message) Message {
			for i, e := range m.Entries {
				if m.From == 1 && e.Term == 4 {
					m.Entries = m.Entries[:i]
					break
				}
			}
			return m
		}
		c.campaign(1)
		c.run(settle)
		if s := c.nodes[1].Status(); s.Role != Leader || s.Term != 4 {
			t.Fatalf("node 1 = %+v, want leader of term 4", s)
		}
		for _, id := range []int{1, 2, 3} {
			if log := c.nodes[id].log; len(log) < 2 || log[1].Term != 2 {
				t.Fatalf("node %d has log %+v, want the term 2 entry at index 2", id, log)
			}
		}
		if len(c.committed) != 0 {
			t.Fatalf("entries of an old term were committed by counting copies: %+v", c.committed)
		}

		// Node 1 crashes. Node 5 can win, and replaces the entry that was on a
		// majority. This is allowed only because it was never committed.
		c.kill(1)
		c.heal()
		c.campaign(5) // term 4: nodes 2 and 3 have already voted in it
		c.campaign(5) // term 5
		c.run(settle)
		if s := c.nodes[5].Status(); s.Role != Leader || s.Term != 5 {
			t.Fatalf("node 5 = %+v, want leader of term 5", s)
		}
		c.rewrite = nil
		c.start(1)
		c.waitForAgreement(c.members)
		if c.committed[1].Term != 3 {
			t.Errorf("index 2 has term %d, want 3", c.committed[1].Term)
		}
	})

	t.Run("e: the old entry is safe under a new one", func(t *testing.T) {
		c := setup(t)
		c.campaign(1)
		c.run(settle)
		if len(c.committed) != 3 {
			t.Fatalf("%d entries committed, want 3: the no-op and the two before it", len(c.committed))
		}
		c.kill(1)
		c.heal()
		for range 5 {
			c.campaign(5) // its last term is 3, so nodes 2 and 3 must refuse
			c.run(settle)
			if c.nodes[5].role == Leader {
				t.Fatal("node 5 won without the committed entries")
			}
		}
		c.start(1)
		c.waitForAgreement(c.members)
	})
}

func TestFastBacktracking(t *testing.T) {
	// 300 entries differ, over 3 terms. Going back one entry at a time would
	// take 300 refusals.
	c := newCluster(t, 3, 1)
	terms := func(blocks ...uint64) (all []uint64) {
		for _, term := range blocks {
			for range 100 {
				all = append(all, term)
			}
		}
		return all
	}
	c.startWithLogs(7, nil, map[int][]uint64{
		1: terms(1, 5, 5, 6), 2: terms(1, 5, 5, 6), 3: terms(1, 2, 3, 4),
	})
	refusals := 0
	c.rewrite = func(m Message) Message {
		if m.Type == AppendEntriesReply && !m.Success {
			refusals++
		}
		return m
	}
	c.campaign(1)
	c.waitForAgreement(c.members)
	if refusals == 0 || refusals > 10 {
		t.Errorf("%d refusals, want between 1 and 10", refusals)
	}
}

// Random crashes, including in the middle of a disk write, together with
// partitions, and messages that are lost, duplicated and reordered. Commands
// arrive the whole time. The cluster checks safety throughout. At the
// end everything is repaired and a leader must appear.
func TestRandomFaults(t *testing.T) {
	forEachCluster(t, 40, func(t *testing.T, c *cluster) {
		c.dropRate, c.dupRate = 0.1, 0.1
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
			for range 4 {
				c.run(time.Duration(c.rand.IntN(100)) * time.Millisecond)
				for _, id := range c.members {
					c.propose(id) // an old leader takes commands too
				}
			}
		}

		c.dropRate, c.dupRate = 0, 0
		c.heal()
		for _, id := range c.members {
			c.disks[id].CrashAt(0)
			if c.nodes[id] == nil {
				c.start(id)
			}
		}
		c.mustPropose(c.waitForLeader(c.members), 1)
		c.waitForAgreement(c.members)
		c.checkDisks()
		if len(c.leaders) < 2 || len(c.committed) < 20 {
			t.Errorf("only %d leaders and %d commits, so this run tested little", len(c.leaders), len(c.committed))
		}
	})
}
