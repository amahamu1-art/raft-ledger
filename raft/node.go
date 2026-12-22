// Package raft is an implementation of the Raft consensus algorithm, following
// Figure 2 of "In Search of an Understandable Consensus Algorithm" (extended
// version). It knows nothing about ledgers.
//
// So far it does leader election only (section 5.2, and the voting rule from
// section 5.4.1).
package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"
)

// Role is what a node currently is.
type Role string

const (
	Follower  Role = "follower"
	Candidate Role = "candidate"
	Leader    Role = "leader"
)

// MessageType says which RPC a message belongs to.
type MessageType string

const (
	RequestVote        MessageType = "request_vote"
	RequestVoteReply   MessageType = "request_vote_reply"
	AppendEntries      MessageType = "append_entries" // only a heartbeat for now
	AppendEntriesReply MessageType = "append_entries_reply"
)

// Message is one half of an RPC. Requests and replies are separate messages, so
// a node never blocks waiting for an answer.
type Message struct {
	Type MessageType
	From int
	To   int
	Term uint64 // the sender's current term

	// RequestVote: the end of the candidate's log.
	LastLogIndex uint64
	LastLogTerm  uint64

	// RequestVoteReply.
	Granted bool
}

// Entry is one entry of the replicated log.
type Entry struct {
	Term    uint64
	Command []byte
}

// Transport sends messages to other nodes. Send must not block. Messages may be
// lost, delayed, duplicated or reordered.
type Transport interface {
	Send(Message)
}

// Clock tells the time. Raft uses it only to decide when to start an election
// or send a heartbeat. A wrong clock can delay progress but never break safety.
type Clock interface {
	Now() time.Time
}

// Config describes one node.
type Config struct {
	ID      int   // 1 or higher, because 0 means "nobody"
	Members []int // every node in the cluster, including this one

	Storage   Storage
	Transport Transport
	Clock     Clock
	Rand      *rand.Rand // for election timeouts; must differ between nodes

	HeartbeatInterval time.Duration
	// ElectionTimeout is the shortest timeout. Each one is chosen at random
	// between this and twice this, so that nodes rarely start at the same time.
	ElectionTimeout time.Duration
}

// Node is one member of a Raft cluster. It acts only when Step or Tick is
// called. It is not safe for concurrent use.
type Node struct {
	cfg   Config
	peers []int // the other members

	// Persistent state. It must be on disk before any message that depends on
	// it is sent; see flush.
	state State
	saved State // what is on disk now
	log   []Entry

	// Volatile state.
	role      Role
	leader    int          // the leader of this term, or 0 if unknown
	votes     map[int]bool // candidate: who voted for this node
	deadline  time.Time    // follower and candidate: when to start an election
	heartbeat time.Time    // leader: when to send the next heartbeat

	outbox []Message
	err    error // set once storage has failed; the node does nothing after that
}

// NewNode starts a node as a follower, using the state in cfg.Storage.
func NewNode(cfg Config) (*Node, error) {
	if cfg.ID < 1 || !slices.Contains(cfg.Members, cfg.ID) {
		return nil, fmt.Errorf("node ID %d must be positive and in the member list %v", cfg.ID, cfg.Members)
	}
	if cfg.HeartbeatInterval <= 0 || cfg.ElectionTimeout < 2*cfg.HeartbeatInterval {
		return nil, errors.New("the election timeout must be at least twice the heartbeat interval")
	}
	n := &Node{cfg: cfg, role: Follower}
	for i, id := range cfg.Members {
		if id < 1 || slices.Contains(cfg.Members[:i], id) {
			return nil, fmt.Errorf("member IDs must be positive and unique: %v", cfg.Members)
		}
		if id != cfg.ID {
			n.peers = append(n.peers, id)
		}
	}
	n.state = cfg.Storage.Load()
	n.saved = n.state
	n.resetElectionTimer()
	return n, nil
}

// Status is a snapshot of a node.
type Status struct {
	ID     int
	Role   Role
	Term   uint64
	Leader int // 0 if unknown
}

// Status returns what the node currently believes. A node that says it is the
// leader may already have been replaced in a later term.
func (n *Node) Status() Status {
	return Status{ID: n.cfg.ID, Role: n.role, Term: n.state.Term, Leader: n.leader}
}

// Tick lets the node act on the passing of time. Call it often compared with
// the heartbeat interval. After an error the node is unusable and the process
// should exit.
func (n *Node) Tick() error {
	if n.err != nil {
		return n.err
	}
	now := n.cfg.Clock.Now()
	switch {
	case n.role == Leader && !now.Before(n.heartbeat):
		n.sendHeartbeats()
	case n.role != Leader && !now.Before(n.deadline):
		n.startElection()
	}
	return n.flush()
}

// Step handles one message from another node. Errors are as for Tick.
func (n *Node) Step(m Message) error {
	if n.err != nil {
		return n.err
	}
	if m.To != n.cfg.ID || !slices.Contains(n.peers, m.From) {
		return nil
	}

	// Any message from a later term means this node is out of date.
	if m.Term > n.state.Term {
		n.becomeFollower(m.Term)
	}

	switch m.Type {
	case RequestVote:
		n.handleRequestVote(m)
	case RequestVoteReply:
		n.handleRequestVoteReply(m)
	case AppendEntries:
		n.handleAppendEntries(m)
	case AppendEntriesReply:
		// Only the term matters for now, and that was handled above.
	}
	return n.flush()
}

// becomeFollower moves to a later term, in which this node has not voted.
func (n *Node) becomeFollower(term uint64) {
	if n.role == Leader {
		// A leader has no election timer running, so start one. Other nodes
		// keep theirs: hearing of a new term is not the same as hearing from a
		// leader.
		n.resetElectionTimer()
	}
	n.state = State{Term: term}
	n.role = Follower
	n.leader = 0
	n.votes = nil
}

func (n *Node) startElection() {
	n.state = State{Term: n.state.Term + 1, VotedFor: n.cfg.ID}
	n.role = Candidate
	n.leader = 0
	n.votes = map[int]bool{n.cfg.ID: true}
	n.resetElectionTimer() // if this election has no winner, try again

	lastIndex, lastTerm := n.lastLog()
	for _, peer := range n.peers {
		n.send(Message{Type: RequestVote, To: peer, LastLogIndex: lastIndex, LastLogTerm: lastTerm})
	}
	n.becomeLeaderIfElected() // a cluster of one needs no other votes
}

func (n *Node) handleRequestVote(m Message) {
	// One vote per term. Voting again for the same candidate is allowed,
	// because the first reply may have been lost.
	free := n.state.VotedFor == 0 || n.state.VotedFor == m.From
	granted := m.Term == n.state.Term && free && n.upToDate(m.LastLogIndex, m.LastLogTerm)
	if granted {
		n.state.VotedFor = m.From
		n.resetElectionTimer()
	}
	// A refusal still carries this node's term, so an old candidate steps down.
	n.send(Message{Type: RequestVoteReply, To: m.From, Granted: granted})
}

// upToDate reports whether a candidate's log is at least as up to date as this
// node's. The later last term wins; if they are equal, the longer log wins.
func (n *Node) upToDate(lastIndex, lastTerm uint64) bool {
	myIndex, myTerm := n.lastLog()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= myIndex
}

// lastLog returns the index and term of the last log entry. The first entry has
// index 1; an empty log gives 0, 0.
func (n *Node) lastLog() (index, term uint64) {
	if len(n.log) == 0 {
		return 0, 0
	}
	return uint64(len(n.log)), n.log[len(n.log)-1].Term
}

func (n *Node) handleRequestVoteReply(m Message) {
	// Ignore votes from an earlier election.
	if n.role != Candidate || m.Term != n.state.Term || !m.Granted {
		return
	}
	n.votes[m.From] = true // a set, so a duplicated message counts once
	n.becomeLeaderIfElected()
}

func (n *Node) becomeLeaderIfElected() {
	if len(n.votes) <= len(n.cfg.Members)/2 {
		return
	}
	n.role = Leader
	n.leader = n.cfg.ID
	n.votes = nil
	n.sendHeartbeats() // at once, so that nobody else starts an election
}

func (n *Node) sendHeartbeats() {
	n.heartbeat = n.cfg.Clock.Now().Add(n.cfg.HeartbeatInterval)
	for _, peer := range n.peers {
		n.send(Message{Type: AppendEntries, To: peer})
	}
}

func (n *Node) handleAppendEntries(m Message) {
	if m.Term == n.state.Term {
		if n.role == Leader {
			n.err = fmt.Errorf("nodes %d and %d both lead term %d", n.cfg.ID, m.From, m.Term)
			return
		}
		// The sender won this term's election. A candidate gives up.
		n.role = Follower
		n.leader = m.From
		n.votes = nil
		n.resetElectionTimer()
	}
	// An old leader learns the current term from this reply and steps down.
	n.send(Message{Type: AppendEntriesReply, To: m.From})
}

func (n *Node) resetElectionTimer() {
	timeout := n.cfg.ElectionTimeout + time.Duration(n.cfg.Rand.Int64N(int64(n.cfg.ElectionTimeout)))
	n.deadline = n.cfg.Clock.Now().Add(timeout)
}

// send queues a message. Nothing leaves the node before flush.
func (n *Node) send(m Message) {
	m.From = n.cfg.ID
	m.Term = n.state.Term
	n.outbox = append(n.outbox, m)
}

// flush ends every Step and Tick. It saves the term and vote if they changed,
// and only then sends the queued messages. If a node could send a vote before
// saving it, it could crash, forget, and vote for someone else in the same term.
func (n *Node) flush() error {
	if n.err == nil && n.state != n.saved {
		if err := n.cfg.Storage.Save(n.state); err != nil {
			n.err = fmt.Errorf("save term and vote: %w", err)
		} else {
			n.saved = n.state
		}
	}
	messages := n.outbox
	n.outbox = nil
	if n.err != nil {
		return n.err // the messages are dropped
	}
	for _, m := range messages {
		n.cfg.Transport.Send(m)
	}
	return nil
}
