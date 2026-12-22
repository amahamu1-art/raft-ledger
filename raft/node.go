// Package raft is an implementation of the Raft consensus algorithm, following
// Figure 2 of "In Search of an Understandable Consensus Algorithm" (extended
// version). It knows nothing about ledgers.
//
// It does leader election (section 5.2) and log replication (sections 5.3 and
// 5.4). It does not do snapshots or membership changes.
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
	AppendEntries      MessageType = "append_entries" // also the heartbeat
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

	// AppendEntries: the new entries, and the entry just before them, which the
	// follower must already have. AppendEntriesReply repeats PrevLogIndex.
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64

	// AppendEntries: counts up with every Read, and the reply repeats it. It
	// proves that the peer still followed this leader after the Read began.
	ReadRound uint64

	// AppendEntriesReply. On success the follower's log matches the leader's up
	// to MatchIndex. Otherwise ConflictTerm is the term of the follower's entry
	// at PrevLogIndex and ConflictIndex is its first entry of that term. If its
	// log is too short, ConflictTerm is 0 and ConflictIndex is where it ends.
	Success       bool
	MatchIndex    uint64
	ConflictTerm  uint64
	ConflictIndex uint64
}

// Entry is one entry of the replicated log. Its index is its position, starting
// at 1. An entry without a command is the no-op that a new leader adds.
type Entry struct {
	Term    uint64 `json:"term"`
	Command []byte `json:"command,omitempty"`
}

// These limits keep one message, and so one record on disk, below
// wal.MaxRecordSize.
const (
	MaxCommandSize    = 128 << 10
	MaxProposal       = 64 // commands in one Propose
	maxMessageEntries = 64
)

// ErrNotLeader is returned by Propose on a node that is not the leader.
var ErrNotLeader = errors.New("not the leader")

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

	// Apply receives every committed entry in order, no-ops included. After a
	// restart it starts again from index 1, because Raft does not know what the
	// receiver remembers. It must not call the node.
	Apply func(index uint64, e Entry)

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
	state     State
	log       []Entry // the entry with index i is log[i-1]
	saved     State   // the state on disk now
	unsavedAt uint64  // the first log index that differs from the disk, or 0

	// Volatile state.
	role      Role
	leader    int          // the leader of this term, or 0 if unknown
	votes     map[int]bool // candidate: who voted for this node
	deadline  time.Time    // follower and candidate: when to start an election
	heartbeat time.Time    // leader: when to send the next heartbeat

	commitIndex uint64 // the last entry known to be committed
	lastApplied uint64 // the last entry given to Apply

	// Leader only, for each peer.
	nextIndex  map[int]uint64 // the next entry to send; a guess
	matchIndex map[int]uint64 // entries known to be on the peer's disk; a fact

	// Leader only, for reads.
	termStart uint64         // the index of this term's no-op
	readRound uint64         // the number of the latest Read
	ackRound  map[int]uint64 // the latest round each peer has confirmed
	reads     []pendingRead  // oldest first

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
	if cfg.Apply == nil {
		return nil, errors.New("Apply must be set")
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
	n.state, n.log = cfg.Storage.Load()
	n.saved = n.state
	n.resetElectionTimer()
	return n, nil
}

// pendingRead is a Read that waits for a majority to confirm this leader.
type pendingRead struct {
	round uint64
	index uint64 // what must be applied before the read may be answered
	done  func(ok bool)
}

// Status is a snapshot of a node.
type Status struct {
	ID     int
	Role   Role
	Term   uint64
	Leader int // 0 if unknown

	LastIndex   uint64
	CommitIndex uint64
}

// Status returns what the node currently believes. A node that says it is the
// leader may already have been replaced in a later term.
func (n *Node) Status() Status {
	lastIndex, _ := n.lastLog()
	return Status{
		ID: n.cfg.ID, Role: n.role, Term: n.state.Term, Leader: n.leader,
		LastIndex: lastIndex, CommitIndex: n.commitIndex,
	}
}

// Propose adds commands to the log if this node is the leader. They get
// consecutive indexes, starting at the one returned, and share one fsync. They
// are not committed yet, and may never be. A command is committed once Apply
// receives an entry with its index and this term. If the entry at that index has
// another term, the command was lost.
//
// After ErrNotLeader the node is still fine. Other errors are as for Tick.
func (n *Node) Propose(commands ...[]byte) (index, term uint64, err error) {
	if n.err != nil {
		return 0, 0, n.err
	}
	if n.role != Leader {
		return 0, 0, ErrNotLeader
	}
	if len(commands) == 0 || len(commands) > MaxProposal {
		return 0, 0, fmt.Errorf("%d commands: must be 1 to %d", len(commands), MaxProposal)
	}
	var entries []Entry
	for _, command := range commands {
		if len(command) == 0 || len(command) > MaxCommandSize {
			return 0, 0, fmt.Errorf("command of %d bytes: size must be 1 to %d", len(command), MaxCommandSize)
		}
		entries = append(entries, Entry{Term: n.state.Term, Command: slices.Clone(command)})
	}
	index, _ = n.lastLog()
	index++
	n.replaceLog(index, entries)
	n.sendEntriesToAll()
	return index, n.state.Term, n.flush()
}

// Read asks whether it is safe to answer a read from what has been applied. It
// calls done(true) at a moment when that is so, or done(false) if this node
// stops being the leader first. done must not call the node.
//
// A leader cannot simply answer from memory. It may have been replaced without
// knowing it, and then its answer could be out of date. So it notes what is
// committed now and waits until a majority confirms that it is still the leader.
// This is the ReadIndex method (section 8 of the paper).
//
// If Read returns an error, done is never called. Errors are as for Propose.
func (n *Node) Read(done func(ok bool)) error {
	if n.err != nil {
		return n.err
	}
	if n.role != Leader {
		return ErrNotLeader
	}
	n.readRound++
	n.reads = append(n.reads, pendingRead{
		round: n.readRound,
		// A new leader does not know yet what is committed. Once its own no-op
		// is, everything before that is too.
		index: max(n.commitIndex, n.termStart),
		done:  done,
	})
	n.sendEntriesToAll()
	return n.flush()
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
		n.sendEntriesToAll()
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
		n.handleAppendEntriesReply(m)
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
		for _, r := range n.reads {
			r.done(false)
		}
		n.reads = nil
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

// termAt returns the term of the entry at index, which must exist. Index 0
// stands for the empty start of every log.
func (n *Node) termAt(index uint64) uint64 {
	if index == 0 {
		return 0
	}
	return n.log[index-1].Term
}

// replaceLog drops every entry from index on and puts the given ones there. All
// changes to the log go through here, so that flush knows what to save.
func (n *Node) replaceLog(index uint64, entries []Entry) {
	n.log = append(n.log[:index-1], entries...)
	if n.unsavedAt == 0 || index < n.unsavedAt {
		n.unsavedAt = index
	}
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

	lastIndex, _ := n.lastLog()
	n.nextIndex = make(map[int]uint64)
	n.matchIndex = make(map[int]uint64)
	n.ackRound = make(map[int]uint64)
	for _, peer := range n.peers {
		n.nextIndex[peer] = lastIndex + 1
	}
	// A leader may only count copies of entries from its own term (see
	// advanceCommit). Without this no-op, older entries would stay uncommitted
	// until the next client command.
	n.termStart = lastIndex + 1
	n.replaceLog(n.termStart, []Entry{{Term: n.state.Term}})
	n.sendEntriesToAll() // at once, so that nobody else starts an election
}

func (n *Node) sendEntriesToAll() {
	n.heartbeat = n.cfg.Clock.Now().Add(n.cfg.HeartbeatInterval)
	for _, peer := range n.peers {
		n.sendEntries(peer)
	}
}

// sendEntries sends a peer the entries it is missing, or a plain heartbeat.
func (n *Node) sendEntries(peer int) {
	prev := n.nextIndex[peer] - 1
	count := min(len(n.log)-int(prev), maxMessageEntries)
	n.send(Message{
		Type: AppendEntries, To: peer,
		PrevLogIndex: prev, PrevLogTerm: n.termAt(prev),
		// Copied, because this node may change its log while the message travels.
		Entries:      slices.Clone(n.log[prev : int(prev)+count]),
		LeaderCommit: n.commitIndex,
		ReadRound:    n.readRound,
	})
	// Assume that it arrives, so the next message does not repeat these entries.
	// If it was lost, the peer refuses the next message and nextIndex goes back.
	n.nextIndex[peer] += uint64(count)
}

func (n *Node) handleAppendEntries(m Message) {
	reply := Message{Type: AppendEntriesReply, To: m.From, PrevLogIndex: m.PrevLogIndex, ReadRound: m.ReadRound}
	if m.Term < n.state.Term {
		// An old leader sees the current term and steps down. The reply says
		// nothing else: it carries this term, so repeating details of a message
		// from an earlier term would make them look current.
		n.send(Message{Type: AppendEntriesReply, To: m.From})
		return
	}
	if n.role == Leader {
		n.err = fmt.Errorf("nodes %d and %d both lead term %d", n.cfg.ID, m.From, m.Term)
		return
	}
	// The sender won this term's election. A candidate gives up.
	n.role = Follower
	n.leader = m.From
	n.votes = nil
	n.resetElectionTimer()

	// The entry before the new ones must match. If it does, then everything
	// before it matches as well (the Log Matching Property).
	lastIndex, _ := n.lastLog()
	if m.PrevLogIndex > lastIndex {
		reply.ConflictIndex = lastIndex + 1
		n.send(reply)
		return
	}
	if term := n.termAt(m.PrevLogIndex); term != m.PrevLogTerm {
		reply.ConflictTerm = term
		reply.ConflictIndex = m.PrevLogIndex
		for n.termAt(reply.ConflictIndex-1) == term {
			reply.ConflictIndex--
		}
		n.send(reply)
		return
	}

	// Skip entries this node already has. Only a real difference may remove
	// anything: a late message can hold fewer entries than are here now, and
	// the extra ones may already be counted by the leader.
	for i, e := range m.Entries {
		index := m.PrevLogIndex + 1 + uint64(i)
		if index <= lastIndex && n.termAt(index) == e.Term {
			continue
		}
		if index <= n.commitIndex {
			n.err = fmt.Errorf("leader %d wants to replace committed entry %d", m.From, index)
			return
		}
		n.replaceLog(index, m.Entries[i:])
		break
	}

	// Entries after the last one in this message have not been compared, so
	// they cannot be treated as committed yet.
	reply.Success = true
	reply.MatchIndex = m.PrevLogIndex + uint64(len(m.Entries))
	n.commitIndex = max(n.commitIndex, min(m.LeaderCommit, reply.MatchIndex))
	n.send(reply)
}

func (n *Node) handleAppendEntriesReply(m Message) {
	if n.role != Leader || m.Term != n.state.Term {
		return
	}
	peer := m.From
	n.ackRound[peer] = max(n.ackRound[peer], m.ReadRound) // even a refusal counts
	lastIndex, _ := n.lastLog()
	if m.Success {
		// Replies can arrive out of order, so never go backwards. flush will
		// check whether this commits anything.
		n.matchIndex[peer] = max(n.matchIndex[peer], m.MatchIndex)
		n.nextIndex[peer] = max(n.nextIndex[peer], m.MatchIndex+1)
		if n.nextIndex[peer] <= lastIndex {
			n.sendEntries(peer)
		}
		return
	}
	if m.PrevLogIndex <= n.matchIndex[peer] {
		return // a late refusal; the peer has caught up since
	}
	// Go back a whole term at a time. If this leader has entries of the
	// conflicting term, the logs may agree up to the last of them. If not, the
	// peer's entries of that term are all wrong.
	next := m.ConflictIndex
	if m.ConflictTerm != 0 {
		for i := m.PrevLogIndex; i > 0 && n.termAt(i) >= m.ConflictTerm; i-- {
			if n.termAt(i) == m.ConflictTerm {
				next = i + 1
				break
			}
		}
	}
	n.nextIndex[peer] = max(next, n.matchIndex[peer]+1)
	n.sendEntries(peer)
}

// advanceCommit commits the latest entry of the current term that a majority
// has on disk. That also commits everything before it.
//
// An entry from an older term is never committed by counting its copies. Even
// on a majority of nodes it can still be replaced by a later leader, as Figure 8
// of the paper shows. flush calls this after saving, so this node's own copy is
// on disk.
func (n *Node) advanceCommit() {
	lastIndex, _ := n.lastLog()
	for index := lastIndex; index > n.commitIndex && n.termAt(index) == n.state.Term; index-- {
		if n.majorityHas(n.matchIndex, index) {
			n.commitIndex = index
			return
		}
	}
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

// majorityHas reports whether this node and enough peers have reached a value.
func (n *Node) majorityHas(reached map[int]uint64, value uint64) bool {
	count := 1 // this node
	for _, peer := range n.peers {
		if reached[peer] >= value {
			count++
		}
	}
	return count > len(n.cfg.Members)/2
}

// finishReads answers the reads that have been confirmed.
func (n *Node) finishReads() {
	for len(n.reads) > 0 {
		r := n.reads[0]
		if n.lastApplied < r.index || !n.majorityHas(n.ackRound, r.round) {
			return
		}
		n.reads = n.reads[1:]
		r.done(true)
	}
}

// flush ends every Step, Tick, Propose and Read. The order matters:
//
//  1. Save the term, vote and log if they changed.
//  2. If this node leads, see what is committed. Its own copy counts only now.
//  3. Send the queued messages. If a node could send a vote or confirm an entry
//     before saving it, it could crash and forget what it promised.
//  4. Apply what is committed, and answer the reads that waited for it.
func (n *Node) flush() error {
	if n.err == nil && (n.state != n.saved || n.unsavedAt != 0) {
		u := Update{State: n.state}
		if n.unsavedAt != 0 {
			u.From = n.unsavedAt
			u.Entries = n.log[n.unsavedAt-1:]
		}
		if err := n.cfg.Storage.Save(u); err != nil {
			n.err = fmt.Errorf("save raft state: %w", err)
		} else {
			n.saved = n.state
			n.unsavedAt = 0
		}
	}
	messages := n.outbox
	n.outbox = nil
	if n.err != nil {
		return n.err // the messages are dropped
	}
	if n.role == Leader {
		n.advanceCommit()
	}
	for _, m := range messages {
		n.cfg.Transport.Send(m)
	}
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		n.cfg.Apply(n.lastApplied, n.log[n.lastApplied-1])
	}
	n.finishReads()
	return nil
}
