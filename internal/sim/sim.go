// Package sim runs a whole cluster with clients in one goroutine, on a
// simulated clock, network and disk, while things go wrong at random. The
// replicas run the same code as the real server.
//
// One seed decides everything: the faults, the message delays and what the
// clients do. So any failure can be replayed exactly.
package sim

import (
	"container/heap"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"time"

	"raft-ledger/internal/simdisk"
	"raft-ledger/ledger"
	"raft-ledger/raft"
	"raft-ledger/replica"
)

// Config describes one run.
type Config struct {
	Seed     uint64
	Nodes    int
	Clients  int
	Duration time.Duration // simulated time with faults

	// CrashStorm also crashes a node every 70 milliseconds or so and restarts it
	// at once. Nodes then often come back in the middle of an election.
	CrashStorm bool

	// These break a safety rule on purpose, to prove that the checks notice.
	SkipFsync     bool // report data as saved without saving it
	SkipVoteSave  bool // do not save the term and vote when they change alone
	SkipReadIndex bool // a node that thinks it leads answers reads from memory
}

// Report says what happened in a run.
type Report struct {
	Transfers, Refused, Reads, Unknown int // client operations by outcome
	Crashes, Partitions, Leaders       int
	Trace                              uint64 // a hash of every event, to compare runs

	history []*operation // for the linearizability check, which the tests do
}

const (
	tick           = 10 * time.Millisecond
	attemptTimeout = 700 * time.Millisecond
	settleTime     = 60 * time.Second // simulated time allowed for recovery
	accountCount   = 4
	startBalance   = 100
	logPath        = "data/raft"
)

func accountName(i int) string { return fmt.Sprintf("account-%d", i) }

type event struct {
	at  time.Time
	seq int // keeps events at the same time in a fixed order
	run func()
}

type eventQueue []event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	if !q[i].at.Equal(q[j].at) {
		return q[i].at.Before(q[j].at)
	}
	return q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(event)) }
func (q *eventQueue) Pop() any {
	old := *q
	last := old[len(old)-1]
	*q = old[:len(old)-1]
	return last
}

type node struct {
	id      int
	disk    *simdisk.Disk
	replica *replica.Replica // nil while the node is down
	life    int              // counts restarts, so that old timers stop
}

type world struct {
	cfg     Config
	rand    *rand.Rand
	now     time.Time
	queue   eventQueue
	seq     int
	members []int
	nodes   map[int]*node
	failure error // the first violation; ends the run

	// The network between nodes. Clients can always reach every node.
	blocked  map[[2]int]bool // from, to
	dropRate float64
	dupRate  float64
	slowRate float64

	// If set, clients keep using the node that answered last. Otherwise they
	// pick a random node every time, which tests more.
	sticky bool
	target *node

	leaders map[uint64]int // term -> leader
	ops     []*operation
	running int // clients still at work
	closing bool
	report  Report
}

// Now implements raft.Clock.
func (w *world) Now() time.Time { return w.now }

// Send implements raft.Transport.
func (w *world) Send(m raft.Message) {
	if m.Type == raft.AppendEntries {
		if old, ok := w.leaders[m.Term]; ok && old != m.From {
			w.fail("term %d has two leaders: %d and %d", m.Term, old, m.From)
		}
		w.leaders[m.Term] = m.From
	}
	copies := 1
	if w.rand.Float64() < w.dupRate {
		copies = 2
	}
	for range copies {
		w.travel(func() {
			if n := w.nodes[m.To]; n.replica != nil && !w.blocked[[2]int{m.From, m.To}] {
				w.trace("message %s %d>%d term %d", m.Type, m.From, m.To, m.Term)
				w.act(n, func(r *replica.Replica) error { return r.Step(m) })
			}
		})
	}
}

// travel runs f after a random network delay, or never. Unequal delays also
// change the order of messages.
func (w *world) travel(f func()) {
	if w.rand.Float64() < w.dropRate {
		return
	}
	delay := time.Duration(1+w.rand.IntN(10)) * time.Millisecond
	if w.rand.Float64() < w.slowRate {
		delay += time.Duration(w.rand.IntN(1000)) * time.Millisecond
	}
	w.after(delay, f)
}

func (w *world) after(d time.Duration, f func()) {
	w.seq++
	heap.Push(&w.queue, event{w.now.Add(d), w.seq, f})
}

func (w *world) fail(format string, args ...any) {
	if w.failure == nil {
		w.failure = fmt.Errorf(format, args...)
	}
}

func (w *world) trace(format string, args ...any) {
	h := fnv.New64a()
	fmt.Fprintf(h, "%d %d ", w.report.Trace, w.now.UnixNano())
	fmt.Fprintf(h, format, args...)
	w.report.Trace = h.Sum64()
}

// runUntil handles events until the condition holds. It reports whether that
// happened within the given simulated time.
func (w *world) runUntil(limit time.Duration, condition func() bool) bool {
	end := w.now.Add(limit)
	for w.failure == nil && !condition() {
		if len(w.queue) == 0 || w.queue[0].at.After(end) {
			w.now = end
			return false
		}
		e := heap.Pop(&w.queue).(event)
		w.now = e.at
		e.run()
	}
	return w.failure == nil
}

// forgetfulStorage loses updates that change only the term or the vote.
type forgetfulStorage struct{ raft.Storage }

func (s forgetfulStorage) Save(u raft.Update) error {
	if u.From == 0 {
		return nil
	}
	return s.Storage.Save(u)
}

func (w *world) start(n *node) {
	file, err := raft.OpenFileStorage(n.disk, logPath)
	if err != nil {
		w.fail("node %d cannot restart: %w", n.id, err)
		return
	}
	var storage raft.Storage = file
	if w.cfg.SkipVoteSave {
		storage = forgetfulStorage{file}
	}
	n.replica, err = replica.New(raft.Config{
		ID: n.id, Members: w.members, Storage: storage, Transport: w, Clock: w,
		Rand:              rand.New(rand.NewPCG(w.rand.Uint64(), 0)),
		HeartbeatInterval: 50 * time.Millisecond, ElectionTimeout: 300 * time.Millisecond,
	})
	if err != nil {
		w.fail("node %d cannot restart: %w", n.id, err)
		return
	}
	n.life++
	life := n.life
	var onTick func()
	onTick = func() {
		if n.replica == nil || n.life != life {
			return
		}
		w.act(n, (*replica.Replica).Tick)
		w.after(tick, onTick)
	}
	w.after(time.Duration(w.rand.Int64N(int64(tick))), onTick)
}

// act lets a node do something. It goes down if its disk crashes meanwhile. Any
// other error means that the node found something impossible.
func (w *world) act(n *node, f func(*replica.Replica) error) {
	if err := f(n.replica); err != nil {
		if !errors.Is(err, simdisk.ErrCrashed) {
			w.fail("node %d: %w", n.id, err)
			return
		}
		w.crash(n)
	}
}

// powerCut stops a node. Its memory is gone, and so is whatever it had not
// fsynced.
func (w *world) powerCut(n *node) {
	damages := []simdisk.Damage{simdisk.LoseAll, simdisk.KeepHalf, simdisk.KeepEnd, simdisk.KeepAll}
	n.disk.Restart(damages[w.rand.IntN(len(damages))])
	n.replica = nil
	w.report.Crashes++
	w.trace("crash %d", n.id)
}

// crash is a power cut after which the node may come back by itself.
func (w *world) crash(n *node) {
	w.powerCut(n)
	// Half the time something restarts the node almost at once, as a process
	// supervisor would. This matters: a node that forgot its vote does harm
	// only if it is back before that election is over.
	if w.rand.IntN(2) == 0 {
		life := n.life
		w.after(time.Duration(1+w.rand.IntN(50))*time.Millisecond, func() {
			if n.replica == nil && n.life == life {
				w.start(n)
			}
		})
	}
}

// injectFault does one random thing to the cluster and plans the next one.
func (w *world) injectFault() {
	if w.closing {
		return
	}
	n := w.nodes[w.members[w.rand.IntN(len(w.members))]]
	kind := w.rand.IntN(8)
	w.trace("fault %d on %d", kind, n.id)
	switch kind {
	case 0:
		if n.replica != nil {
			w.crash(n)
		}
	case 1: // crash in the middle of a disk operation
		if n.replica != nil {
			n.disk.CrashAt(n.disk.Ops() + 1 + w.rand.IntN(6))
		}
	case 2, 3:
		w.restartAll()
	case 4: // split the nodes in two groups
		side := make(map[int]int)
		for _, id := range w.members {
			side[id] = w.rand.IntN(2)
		}
		for _, a := range w.members {
			for _, b := range w.members {
				w.blocked[[2]int{a, b}] = side[a] != side[b]
			}
		}
		w.report.Partitions++
	case 5: // some links fail in one direction only
		for _, a := range w.members {
			for _, b := range w.members {
				w.blocked[[2]int{a, b}] = w.rand.IntN(4) == 0
			}
		}
		w.report.Partitions++
	case 6:
		clear(w.blocked)
	case 7: // the network gets better or worse
		w.dropRate = w.rand.Float64() * 0.2
		w.dupRate = w.rand.Float64() * 0.2
		w.slowRate = w.rand.Float64() * 0.1
	}
	w.after(time.Duration(50+w.rand.IntN(600))*time.Millisecond, w.injectFault)
}

func (w *world) storm() {
	if w.closing {
		return
	}
	if n := w.nodes[w.members[w.rand.IntN(len(w.members))]]; n.replica != nil {
		w.crash(n)
		w.start(n)
	}
	w.after(time.Duration(20+w.rand.IntN(100))*time.Millisecond, w.storm)
}

func (w *world) restartAll() {
	for _, id := range w.members {
		if n := w.nodes[id]; n.replica == nil {
			w.start(n)
		}
	}
}

// newWorld starts all nodes. No simulated time has passed yet.
func newWorld(cfg Config) *world {
	w := &world{
		cfg: cfg, rand: rand.New(rand.NewPCG(cfg.Seed, 0)), now: time.Unix(0, 0),
		nodes: make(map[int]*node), blocked: make(map[[2]int]bool), leaders: make(map[uint64]int),
	}
	for id := 1; id <= cfg.Nodes; id++ {
		w.members = append(w.members, id)
	}
	for _, id := range w.members {
		w.nodes[id] = &node{id: id, disk: simdisk.New()}
		w.start(w.nodes[id])
	}
	return w
}

// Run does one run and checks it. An error is a violation of what the ledger
// promises, or a cluster that did not recover.
func Run(cfg Config) (Report, error) {
	w := newWorld(cfg)
	err := w.run()
	w.report.Leaders = len(w.leaders)
	w.report.history = w.ops
	return w.report, err
}

func (w *world) run() error {
	// Set up while nothing is wrong yet.
	ready := false
	w.setUp(func() { ready = true })
	if !w.runUntil(settleTime, func() bool { return ready }) {
		return w.stuck("the accounts were not created")
	}

	if w.cfg.SkipFsync {
		for _, id := range w.members {
			w.nodes[id].disk.IgnoreSyncs()
		}
	}
	for i := range w.cfg.Clients {
		w.running++
		w.startClient(i)
	}
	w.injectFault()
	if w.cfg.CrashStorm {
		w.storm()
	}
	w.runUntil(w.cfg.Duration, func() bool { return false })

	// Repair everything. The cluster must then recover by itself.
	w.closing = true
	clear(w.blocked)
	w.dropRate, w.dupRate, w.slowRate = 0, 0, 0
	for _, id := range w.members {
		w.nodes[id].disk.CrashAt(0)
	}
	w.restartAll()
	if !w.runUntil(settleTime, func() bool { return w.running == 0 }) {
		return w.stuck("some clients never got an answer")
	}
	if !w.runUntil(settleTime, w.caughtUp) {
		return w.stuck("some nodes never caught up")
	}
	return w.checkLedgers()
}

func (w *world) stuck(what string) error {
	if w.failure != nil {
		return w.failure
	}
	return errors.New(what)
}

// caughtUp reports whether all nodes have applied one and the same log.
func (w *world) caughtUp() bool {
	first := w.nodes[1].replica.Status()
	for _, id := range w.members {
		st := w.nodes[id].replica.Status()
		if st.Leader == 0 || st.Applied != st.LastIndex || st.Applied != first.Applied || st.Term != first.Term {
			return false
		}
	}
	return true
}

// checkLedgers compares the nodes with each other and with what the clients saw.
func (w *world) checkLedgers() error {
	first := w.nodes[1].replica.Ledger()
	for _, id := range w.members {
		l := w.nodes[id].replica.Ledger()
		if err := l.Check(); err != nil {
			return fmt.Errorf("node %d: %w", id, err)
		}
		if l.Digest() != first.Digest() {
			return fmt.Errorf("nodes 1 and %d have different ledgers", id)
		}
		if got := l.CustomerTotal(); got != accountCount*startBalance {
			return fmt.Errorf("node %d holds %d in total, want %d", id, got, accountCount*startBalance)
		}
	}

	applied := make(map[string]ledger.Transaction)
	for _, tx := range first.Journal() {
		if _, ok := applied[tx.ID]; ok {
			return fmt.Errorf("transaction %s was applied twice", tx.ID)
		}
		applied[tx.ID] = tx
	}
	for _, op := range w.ops {
		if op.read {
			continue
		}
		tx, ok := applied[op.tx.ID]
		op.applied = ok
		if op.outcome == succeeded && !ok {
			return fmt.Errorf("acknowledged transaction %s is missing", op.tx.ID)
		}
		if op.outcome == refused && ok {
			return fmt.Errorf("transaction %s was refused but applied", op.tx.ID)
		}
		if ok && !slices.Equal(tx.Entries, op.tx.Entries) {
			return fmt.Errorf("transaction %s was changed", op.tx.ID)
		}
	}
	return nil
}
