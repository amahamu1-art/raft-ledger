package raft

import (
	"encoding/json"
	"errors"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
	"time"

	"raft-ledger/internal/simdisk"
	"raft-ledger/wal"
)

// recorder is a Transport and a Storage that remembers what a node did.
type recorder struct {
	state   State
	log     []Entry
	saveErr error
	events  []string // "save" and "send", in order
	sent    []Message
}

func (r *recorder) Load() (State, []Entry) { return r.state, slices.Clone(r.log) }

func (r *recorder) Save(u Update) error {
	r.events = append(r.events, "save")
	if r.saveErr != nil {
		return r.saveErr
	}
	r.state = u.State
	if u.From != 0 {
		r.log = append(r.log[:u.From-1:u.From-1], u.Entries...)
	}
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
		Apply: func(uint64, Entry) {},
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
	good := Config{ID: 1, Members: []int{1, 2, 3}, HeartbeatInterval: testHeartbeat, ElectionTimeout: testElection, Apply: func(uint64, Entry) {}}
	for name, change := range map[string]func(*Config){
		"":                    func(*Config) {}, // the only valid one
		"no Apply":            func(c *Config) { c.Apply = nil },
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
		if _, err := NewNode(cfg); (err == nil) != (name == "") {
			t.Errorf("%q: error = %v", name, err)
		}
	}
}

// entriesOf makes a log with these terms.
func entriesOf(terms ...uint64) (log []Entry) {
	for _, term := range terms {
		log = append(log, Entry{Term: term, Command: []byte{byte(term)}})
	}
	return log
}

func TestFollowerAppendRules(t *testing.T) {
	// The follower is in term 5 with the log 1 1 2 2 2.
	tests := []struct {
		name  string
		m     Message
		reply Message
		log   []uint64
	}{
		{"new entry", Message{PrevLogIndex: 5, PrevLogTerm: 2, Entries: entriesOf(5)},
			Message{Success: true, MatchIndex: 6}, []uint64{1, 1, 2, 2, 2, 5}},
		{"log too short", Message{PrevLogIndex: 8, PrevLogTerm: 5, Entries: entriesOf(5)},
			Message{ConflictIndex: 6}, []uint64{1, 1, 2, 2, 2}},
		{"wrong previous term", Message{PrevLogIndex: 5, PrevLogTerm: 4, Entries: entriesOf(5)},
			Message{ConflictTerm: 2, ConflictIndex: 3}, []uint64{1, 1, 2, 2, 2}},
		{"replace the end", Message{PrevLogIndex: 3, PrevLogTerm: 2, Entries: entriesOf(4)},
			Message{Success: true, MatchIndex: 4}, []uint64{1, 1, 2, 4}},
		{"a late short message removes nothing", Message{PrevLogIndex: 1, PrevLogTerm: 1, Entries: entriesOf(1, 2)},
			Message{Success: true, MatchIndex: 3}, []uint64{1, 1, 2, 2, 2}},
		{"a heartbeat removes nothing", Message{PrevLogIndex: 2, PrevLogTerm: 1},
			Message{Success: true, MatchIndex: 2}, []uint64{1, 1, 2, 2, 2}},
		{"replace everything", Message{Entries: entriesOf(3)},
			Message{Success: true, MatchIndex: 1}, []uint64{3}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := &recorder{state: State{Term: 5}, log: entriesOf(1, 1, 2, 2, 2)}
			n, _ := newTestNode(t, r)
			tt.m.Type, tt.m.From, tt.m.Term = AppendEntries, 2, 5
			mustStep(t, n, tt.m)
			want := tt.reply
			want.Type, want.From, want.To, want.Term, want.PrevLogIndex = AppendEntriesReply, 1, 2, 5, tt.m.PrevLogIndex
			if len(r.sent) != 1 || !reflect.DeepEqual(r.sent[0], want) {
				t.Errorf("reply = %+v, want %+v", r.sent, want)
			}
			if !reflect.DeepEqual(n.log, entriesOf(tt.log...)) || !reflect.DeepEqual(r.log, n.log) {
				t.Errorf("log = %v, on disk %v, want terms %v", n.log, r.log, tt.log)
			}
		})
	}
}

func TestFollowerCommitsOnlyWhatItCompared(t *testing.T) {
	r := &recorder{state: State{Term: 5}, log: entriesOf(1, 1, 2, 2, 2)}
	n, _ := newTestNode(t, r)
	// The leader has committed 5 entries, but this message only shows that the
	// first 2 are the same here.
	mustStep(t, n, Message{Type: AppendEntries, From: 2, Term: 5, PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 5})
	if n.commitIndex != 2 {
		t.Errorf("commit index = %d, want 2", n.commitIndex)
	}
	// Replacing a committed entry means that something is badly broken.
	err := n.Step(Message{Type: AppendEntries, From: 2, To: 1, Term: 5, Entries: entriesOf(4)})
	if err == nil || n.log[0].Term != 1 {
		t.Errorf("error = %v, log = %v; want a refusal", err, n.log)
	}
}

func TestEntriesAreSavedBeforeConfirming(t *testing.T) {
	r := &recorder{state: State{Term: 5}}
	n, _ := newTestNode(t, r)
	m := Message{Type: AppendEntries, From: 2, To: 1, Term: 5, Entries: entriesOf(5)}
	mustStep(t, n, m)
	if !slices.Equal(r.events, []string{"save", "send"}) {
		t.Errorf("events = %v, want save then send", r.events)
	}
	r.saveErr = errors.New("disk is broken")
	r.sent = nil
	m.PrevLogIndex, m.PrevLogTerm = 1, 5
	if err := n.Step(m); err == nil || len(r.sent) != 0 {
		t.Errorf("error = %v and sent %v; want an error and silence", err, r.sent)
	}
}

func TestRead(t *testing.T) {
	r := &recorder{}
	n, clock := newTestNode(t, r)
	if err := n.Read(func(bool) { t.Error("done was called") }); !errors.Is(err, ErrNotLeader) {
		t.Errorf("follower: error = %v, want ErrNotLeader", err)
	}
	campaign(t, n, clock)
	for _, from := range []int{2, 3} {
		mustStep(t, n, Message{Type: RequestVoteReply, From: from, Term: 1, Granted: true})
	}
	var results []bool
	read := func() {
		t.Helper()
		if err := n.Read(func(ok bool) { results = append(results, ok) }); err != nil {
			t.Fatal(err)
		}
	}
	confirm := func(from int, match, round uint64) {
		mustStep(t, n, Message{Type: AppendEntriesReply, From: from, Term: 1, Success: true, MatchIndex: match, ReadRound: round})
	}

	read() // round 1
	confirm(2, 0, 1)
	confirm(3, 0, 1)
	if len(results) != 0 {
		t.Fatal("answered before this term's no-op was committed")
	}
	confirm(2, 1, 1)
	confirm(3, 1, 1)
	if !slices.Equal(results, []bool{true}) {
		t.Fatalf("results = %v, want one success", results)
	}

	read() // round 2
	confirm(2, 1, 2)
	confirm(2, 1, 2) // the same peer again
	confirm(3, 1, 1) // sent before this read began
	if len(results) != 1 {
		t.Fatal("answered without a majority for this round")
	}
	mustStep(t, n, Message{Type: RequestVote, From: 4, Term: 2})
	if !slices.Equal(results, []bool{true, false}) {
		t.Errorf("results = %v, want a failure after losing leadership", results)
	}
}

// A leader counts its read rounds from 0 again after a restart. If a refusal of
// a message from an earlier term repeated that message's round, the restarted
// leader could take it for a confirmation in the new term, and answer a read
// with old data. The simulator found this with seed 144.
func TestRefusalOfOldTermConfirmsNothing(t *testing.T) {
	r := &recorder{state: State{Term: 5}}
	n, _ := newTestNode(t, r)
	mustStep(t, n, Message{Type: AppendEntries, From: 2, Term: 4, PrevLogIndex: 3, ReadRound: 9})
	want := Message{Type: AppendEntriesReply, From: 1, To: 2, Term: 5}
	if len(r.sent) != 1 || !reflect.DeepEqual(r.sent[0], want) {
		t.Errorf("reply = %+v, want only the current term: %+v", r.sent, want)
	}
}

func TestPropose(t *testing.T) {
	r := &recorder{}
	n, clock := newTestNode(t, r)
	if _, _, err := n.Propose([]byte("x")); !errors.Is(err, ErrNotLeader) {
		t.Errorf("follower: error = %v, want ErrNotLeader", err)
	}
	campaign(t, n, clock)
	for _, from := range []int{2, 3} {
		mustStep(t, n, Message{Type: RequestVoteReply, From: from, Term: 1, Granted: true})
	}
	if _, _, err := n.Propose(nil); err == nil {
		t.Error("an empty command was accepted, but it would look like a no-op")
	}
	if _, _, err := n.Propose(make([]byte, MaxCommandSize+1)); err == nil {
		t.Error("an oversized command was accepted")
	}
	index, term, err := n.Propose([]byte("x"))
	if index != 2 || term != 1 || err != nil { // index 1 is the no-op
		t.Errorf("Propose = %d, %d, %v; want 2, 1, nil", index, term, err)
	}
	if n.commitIndex != 0 {
		t.Errorf("commit index = %d before any peer answered", n.commitIndex)
	}
}

func TestLargestUpdateFitsInOneRecord(t *testing.T) {
	u := Update{State: State{Term: 1 << 63, VotedFor: 1 << 62}, From: 1 << 63}
	for range maxMessageEntries {
		u.Entries = append(u.Entries, Entry{Term: 1 << 63, Command: make([]byte, MaxCommandSize)})
	}
	data, err := json.Marshal(u)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) > wal.MaxRecordSize {
		t.Errorf("largest update is %d bytes, limit is %d", len(data), wal.MaxRecordSize)
	}
}

// Replace the end of the log and crash during every disk operation of it. The
// log afterwards must be the old one or the new one, never a mix.
func TestStorageCrashWhileReplacingEntries(t *testing.T) {
	oldUpdate := Update{State: State{Term: 2}, From: 1, Entries: entriesOf(1, 1, 2, 2)}
	newUpdate := Update{State: State{Term: 3, VotedFor: 2}, From: 3, Entries: entriesOf(3)}
	for _, damage := range []simdisk.Damage{simdisk.LoseAll, simdisk.KeepHalf, simdisk.KeepEnd, simdisk.KeepAll} {
		for op := 1; op <= 3; op++ { // write, sync, and no crash at all
			disk := simdisk.New()
			s, err := OpenFileStorage(disk, "data/raft")
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Save(oldUpdate); err != nil {
				t.Fatal(err)
			}
			disk.CrashAt(disk.Ops() + op)
			saveErr := s.Save(newUpdate)
			if (saveErr == nil) != (op == 3) {
				t.Fatalf("operation %d: Save error = %v", op, saveErr)
			}
			disk.Restart(damage)
			s, err = OpenFileStorage(disk, "data/raft")
			if err != nil {
				t.Fatal(err)
			}
			state, log := s.Load()
			isOld := state == oldUpdate.State && reflect.DeepEqual(log, entriesOf(1, 1, 2, 2))
			isNew := state == newUpdate.State && reflect.DeepEqual(log, entriesOf(1, 1, 3))
			if !isNew && (!isOld || saveErr == nil) {
				t.Errorf("operation %d: loaded %+v %v (Save error %v)", op, state, log, saveErr)
			}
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
		if got, _ := s.Load(); got != want {
			t.Fatalf("loaded %+v, want %+v", got, want)
		}
		want = State{Term: uint64(i + 1), VotedFor: i%3 + 1}
		if err := s.Save(Update{State: want}); err != nil {
			t.Fatal(err)
		}
		disk.Restart(simdisk.LoseAll)
	}
}

// A message may still be waiting to go out when the sender's log changes.
func TestSentMessageDoesNotChange(t *testing.T) {
	r := &recorder{}
	n, clock := newTestNode(t, r)
	campaign(t, n, clock)
	for _, from := range []int{2, 3} {
		mustStep(t, n, Message{Type: RequestVoteReply, From: from, Term: 1, Granted: true})
	}
	r.sent = nil
	if _, _, err := n.Propose([]byte("mine")); err != nil {
		t.Fatal(err)
	}
	sent := r.sent[0]
	// The leader of term 2 replaces both of this node's entries.
	mustStep(t, n, Message{Type: AppendEntries, From: 2, Term: 2, Entries: entriesOf(2, 2)})
	if len(sent.Entries) != 1 || string(sent.Entries[0].Command) != "mine" {
		t.Errorf("the message now holds %+v", sent.Entries)
	}
}
