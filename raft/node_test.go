package raft

import (
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"raft-ledger/internal/simdisk"
)

// recorder is a Transport and a Storage that remembers what a node did.
type recorder struct {
	state   State
	saveErr error
	events  []string // "save" and "send", in order
	sent    []Message
}

func (r *recorder) Load() State { return r.state }

func (r *recorder) Save(s State) error {
	r.events = append(r.events, "save")
	if r.saveErr != nil {
		return r.saveErr
	}
	r.state = s
	return nil
}

func (r *recorder) Send(m Message) {
	r.events = append(r.events, "send")
	r.sent = append(r.sent, m)
}

// newTestNode returns node 1 of a cluster of five.
func newTestNode(t *testing.T, r *recorder) (*Node, *fakeClock) {
	t.Helper()
	clock := &fakeClock{now: time.Unix(0, 0)}
	n, err := NewNode(Config{
		ID: 1, Members: []int{1, 2, 3, 4, 5},
		Storage: r, Transport: r, Clock: clock, Rand: rand.New(rand.NewPCG(1, 1)),
		HeartbeatInterval: testHeartbeat, ElectionTimeout: testElection,
	})
	if err != nil {
		t.Fatal(err)
	}
	return n, clock
}

func mustStep(t *testing.T, n *Node, m Message) {
	t.Helper()
	m.To = 1
	if err := n.Step(m); err != nil {
		t.Fatal(err)
	}
}

// campaign lets the election timer run out.
func campaign(t *testing.T, n *Node, clock *fakeClock) {
	t.Helper()
	clock.now = clock.now.Add(2 * testElection)
	if err := n.Tick(); err != nil {
		t.Fatal(err)
	}
	if n.role != Candidate {
		t.Fatalf("role = %s, want candidate", n.role)
	}
}

func TestVotingRules(t *testing.T) {
	log := []Entry{{Term: 1}, {Term: 3}, {Term: 3}} // last index 3, last term 3
	tests := []struct {
		name     string
		votedFor int
		term     uint64 // the candidate's; the voter is in term 5
		index    uint64
		logTerm  uint64
		want     bool
	}{
		{"same log", 0, 5, 3, 3, true},
		{"longer log", 0, 5, 4, 3, true},
		{"shorter log", 0, 5, 2, 3, false},
		{"later last term beats length", 0, 5, 1, 4, true},
		{"earlier last term loses despite length", 0, 5, 9, 2, false},
		{"already voted for another", 3, 5, 3, 3, false},
		{"asked again by the same candidate", 2, 5, 3, 3, true},
		{"old term", 0, 4, 3, 3, false},
		{"new term frees the vote", 3, 6, 3, 3, true},
		{"new term but shorter log", 3, 6, 2, 3, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := &recorder{state: State{Term: 5, VotedFor: tt.votedFor}}
			n, _ := newTestNode(t, r)
			n.log = log
			mustStep(t, n, Message{Type: RequestVote, From: 2, Term: tt.term, LastLogIndex: tt.index, LastLogTerm: tt.logTerm})
			if len(r.sent) != 1 || r.sent[0].Granted != tt.want || r.sent[0].To != 2 {
				t.Fatalf("reply = %+v, want granted = %v", r.sent, tt.want)
			}
			if want := max(5, tt.term); r.sent[0].Term != want || r.state.Term != want {
				t.Errorf("replied with term %d and saved term %d, want %d", r.sent[0].Term, r.state.Term, want)
			}
			if tt.want && r.state.VotedFor != 2 {
				t.Errorf("saved vote = %d, want 2", r.state.VotedFor)
			}
		})
	}
}

func TestStateIsSavedBeforeSending(t *testing.T) {
	r := &recorder{}
	n, clock := newTestNode(t, r)
	mustStep(t, n, Message{Type: RequestVote, From: 2, Term: 1})
	if len(r.events) != 2 || r.events[0] != "save" || r.events[1] != "send" {
		t.Errorf("granting a vote did %v, want save then send", r.events)
	}
	r.events = nil
	campaign(t, n, clock)
	if len(r.events) != 5 || r.events[0] != "save" {
		t.Errorf("starting an election did %v, want one save then four sends", r.events)
	}
	// Nothing changes on an ordinary heartbeat, so it costs no fsync.
	mustStep(t, n, Message{Type: AppendEntries, From: 2, Term: 2})
	r.events = nil
	mustStep(t, n, Message{Type: AppendEntries, From: 2, Term: 2})
	if len(r.events) != 1 || r.events[0] != "send" {
		t.Errorf("a heartbeat did %v, want only a send", r.events)
	}
}

func TestNodeIsSilentAfterFailedSave(t *testing.T) {
	broken := errors.New("disk is broken")
	r := &recorder{saveErr: broken}
	n, clock := newTestNode(t, r)
	vote := Message{Type: RequestVote, From: 2, To: 1, Term: 1}
	if err := n.Step(vote); !errors.Is(err, broken) {
		t.Fatalf("Step error = %v, want %v", err, broken)
	}
	r.saveErr = nil // the disk claims to work again, but the node must not trust it
	if err := n.Step(vote); !errors.Is(err, broken) {
		t.Errorf("Step error = %v, want the first error again", err)
	}
	clock.now = clock.now.Add(time.Hour)
	if err := n.Tick(); !errors.Is(err, broken) {
		t.Errorf("Tick error = %v, want the first error again", err)
	}
	if len(r.sent) != 0 {
		t.Errorf("sent %+v after the disk failed", r.sent)
	}
}

func TestOnlyRealVotesCount(t *testing.T) {
	r := &recorder{}
	n, clock := newTestNode(t, r)
	campaign(t, n, clock) // term 1
	campaign(t, n, clock) // term 2; it needs two votes besides its own
	yes := func(from int, term uint64) Message {
		return Message{Type: RequestVoteReply, From: from, Term: term, Granted: true}
	}
	for _, m := range []Message{
		yes(2, 2), yes(2, 2), // a duplicate
		yes(3, 1), // from the previous election
		yes(9, 2), // not a member
		{Type: RequestVoteReply, From: 4, Term: 2, Granted: false},
	} {
		mustStep(t, n, m)
	}
	if n.role != Candidate {
		t.Fatalf("role = %s after one real vote, want candidate", n.role)
	}
	mustStep(t, n, yes(5, 2))
	if n.role != Leader {
		t.Fatalf("role = %s with a majority, want leader", n.role)
	}
}

func TestElectionTimer(t *testing.T) {
	// The timer restarts only on a granted vote or a message from the current
	// leader. Restarting it on anything else could keep a needed election away.
	tests := []struct {
		name   string
		m      Message
		resets bool
	}{
		{"heartbeat", Message{Type: AppendEntries, From: 2, Term: 5}, true},
		{"old leader's heartbeat", Message{Type: AppendEntries, From: 2, Term: 4}, false},
		{"granted vote", Message{Type: RequestVote, From: 2, Term: 6, LastLogIndex: 1, LastLogTerm: 1}, true},
		{"refused vote in a new term", Message{Type: RequestVote, From: 2, Term: 6}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := &recorder{state: State{Term: 5}}
			n, clock := newTestNode(t, r)
			n.log = []Entry{{Term: 1}}
			before := n.deadline
			clock.now = clock.now.Add(testElection)
			mustStep(t, n, tt.m)
			// The new deadline is at least one timeout after now, and so later
			// than any deadline chosen at the start.
			if got := n.deadline != before; got != tt.resets {
				t.Errorf("timer restarted = %v, want %v", got, tt.resets)
			}
		})
	}
}

func TestSingleNodeElectsItself(t *testing.T) {
	c := newCluster(t, 1, 1)
	if got := c.waitForLeader(c.members); got != 1 {
		t.Errorf("leader = %d, want 1", got)
	}
}

func TestInvalidConfig(t *testing.T) {
	good := Config{ID: 1, Members: []int{1, 2, 3}, HeartbeatInterval: testHeartbeat, ElectionTimeout: testElection}
	for name, change := range map[string]func(*Config){
		"ID is not a member":  func(c *Config) { c.ID = 4 },
		"ID is zero":          func(c *Config) { c.ID, c.Members = 0, []int{0, 1} },
		"duplicate member":    func(c *Config) { c.Members = []int{1, 2, 2} },
		"duplicate of itself": func(c *Config) { c.Members = []int{1, 1, 2} },
		"timeout too short":   func(c *Config) { c.ElectionTimeout = testHeartbeat },
	} {
		cfg := good
		change(&cfg)
		r := &recorder{}
		cfg.Storage, cfg.Transport, cfg.Clock = r, r, &fakeClock{}
		cfg.Rand = rand.New(rand.NewPCG(1, 1))
		if _, err := NewNode(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestFileStorageSurvivesPowerCut(t *testing.T) {
	disk := simdisk.New()
	var want State
	for i := range 5 {
		s, err := OpenFileStorage(disk, "data/raft")
		if err != nil {
			t.Fatal(err)
		}
		if got := s.Load(); got != want {
			t.Fatalf("loaded %+v, want %+v", got, want)
		}
		want = State{Term: uint64(i + 1), VotedFor: i%3 + 1}
		if err := s.Save(want); err != nil {
			t.Fatal(err)
		}
		disk.Restart(simdisk.LoseAll)
	}
}
