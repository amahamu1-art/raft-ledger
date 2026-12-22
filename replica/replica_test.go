package replica

import (
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"raft-ledger/ledger"
	"raft-ledger/raft"
)

// memory is a Storage, Transport and Clock for one replica.
type memory struct {
	now  time.Time
	sent []raft.Message
}

func (m *memory) Load() (raft.State, []raft.Entry) { return raft.State{}, nil }
func (m *memory) Save(raft.Update) error           { return nil }
func (m *memory) Send(msg raft.Message)            { m.sent = append(m.sent, msg) }
func (m *memory) Now() time.Time                   { return m.now }

func newReplica(t *testing.T, members ...int) (*Replica, *memory) {
	t.Helper()
	m := &memory{now: time.Unix(0, 0)}
	r, err := New(raft.Config{
		ID: 1, Members: members, Storage: m, Transport: m, Clock: m, Rand: rand.New(rand.NewPCG(1, 1)),
		HeartbeatInterval: 50 * time.Millisecond, ElectionTimeout: 300 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	m.now = m.now.Add(time.Second)
	if err := r.Tick(); err != nil { // starts an election in term 1
		t.Fatal(err)
	}
	return r, m
}

func account(id string) Command { return Command{CreateAccount: &ledger.Account{ID: id}} }

func write(t *testing.T, r *Replica, c Command) *Result {
	t.Helper()
	result := &Result{Err: errors.New("no answer yet")}
	if err := r.Write([]Write{{Command: c, Done: func(res Result) { *result = res }}}); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestRefusalsAreResults(t *testing.T) {
	r, _ := newReplica(t, 1)
	if res := write(t, r, account("a")); res.Err != nil || res.Replayed {
		t.Errorf("create = %+v", res)
	}
	if res := write(t, r, account("a")); res.Err != nil || !res.Replayed {
		t.Errorf("create again = %+v, want a replay", res)
	}
	tx := ledger.Transaction{ID: "t", Entries: []ledger.Entry{
		{Account: "a", Side: ledger.Debit, Amount: 1}, {Account: "b", Side: ledger.Credit, Amount: 1},
	}}
	if res := write(t, r, Command{Post: &tx}); !errors.Is(res.Err, ledger.ErrUnknownAccount) {
		t.Errorf("post to an unknown account = %+v", res)
	}
	write(t, r, account("b"))
	before := r.Status().LastIndex
	if res := write(t, r, Command{Post: &tx}); !errors.Is(res.Err, ledger.ErrInsufficientFunds) {
		t.Errorf("overdraft = %+v", res)
	}
	if r.Status().LastIndex != before+1 {
		t.Error("the overdraft was not decided through the log")
	}
	if res := write(t, r, account("")); !errors.Is(res.Err, ledger.ErrInvalid) {
		t.Errorf("invalid ID = %+v", res)
	}
	if r.Status().LastIndex != before+1 {
		t.Error("a malformed command reached the log")
	}
}

func TestWriteIsAnsweredOnlyAfterCommit(t *testing.T) {
	r, _ := newReplica(t, 1, 2, 3)
	step := func(m raft.Message) {
		t.Helper()
		m.To = 1
		if err := r.Step(m); err != nil {
			t.Fatal(err)
		}
	}
	if res := write(t, r, account("a")); !errors.Is(res.Err, ErrNotLeader) {
		t.Errorf("candidate: %+v, want ErrNotLeader", res)
	}
	step(raft.Message{Type: raft.RequestVoteReply, From: 2, Term: 1, Granted: true})

	first := write(t, r, account("a")) // index 2, after the no-op
	if first.Err == nil {
		t.Fatal("answered before a majority had it")
	}
	step(raft.Message{Type: raft.AppendEntriesReply, From: 2, Term: 1, Success: true, MatchIndex: 2})
	if first.Err != nil {
		t.Fatalf("result after commit = %v", first.Err)
	}

	// The leader of term 2 puts something else at index 3.
	second := write(t, r, account("b"))
	step(raft.Message{Type: raft.AppendEntries, From: 3, Term: 2, PrevLogIndex: 2, PrevLogTerm: 1,
		Entries: []raft.Entry{{Term: 2}}, LeaderCommit: 3})
	if !errors.Is(second.Err, ErrLost) {
		t.Errorf("result = %v, want ErrLost", second.Err)
	}
	if _, _, err := r.Ledger().Balance("b"); !errors.Is(err, ledger.ErrUnknownAccount) {
		t.Error("the lost command was applied")
	}
}

// If this were not so, one legal request could make Propose fail for a whole
// group and stop the node.
func TestLargestCommandFits(t *testing.T) {
	r, _ := newReplica(t, 1)
	id := strings.Repeat("\x01", ledger.MaxIDLength) // JSON turns this byte into six
	tx := ledger.Transaction{ID: id}
	for i := range ledger.MaxEntries {
		side := []ledger.Side{ledger.Debit, ledger.Credit}[i%2]
		tx.Entries = append(tx.Entries, ledger.Entry{Account: id, Side: side, Amount: 1 << 56})
	}
	write(t, r, account(id))
	if res := write(t, r, Command{Post: &tx}); res.Err != nil {
		t.Error(res.Err)
	}
}
