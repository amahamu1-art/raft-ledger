package sim

import (
	"fmt"
	"time"

	"raft-ledger/internal/dashboard"
	"raft-ledger/ledger"
	"raft-ledger/replica"
)

// Live is a simulated cluster that someone controls while it runs. The browser
// demo uses it. Nothing goes wrong unless the user makes it. It implements
// dashboard.Cluster and is not safe for concurrent use.
type Live struct {
	w         *world
	cut       map[int]bool
	completed func() // called after every transfer
	transfers int
}

const (
	liveNodes     = 5
	liveClients   = 8
	liveCustomers = 20
	liveDeposit   = 5_000
	livePause     = 120 * time.Millisecond

	// The cluster never forgets a transfer, so without a limit a forgotten
	// browser tab would use more and more memory.
	liveLimit = 30_000

	// LiveTotal is the money that all customers hold together.
	LiveTotal = liveCustomers * liveDeposit
)

// NewLive starts a cluster whose clients keep moving money between accounts.
func NewLive(seed uint64, completed func()) *Live {
	w := newWorld(Config{Seed: seed, Nodes: liveNodes})
	w.sticky = true
	l := &Live{w: w, completed: completed}
	commands := []replica.Command{{CreateAccount: &ledger.Account{ID: "bank", AllowOverdraft: true}}}
	for i := range liveCustomers {
		tx := transfer(fmt.Sprintf("deposit-%d", i), "bank", accountName(i), liveDeposit)
		commands = append(commands,
			replica.Command{CreateAccount: &ledger.Account{ID: accountName(i)}}, replica.Command{Post: &tx})
	}
	w.writeAll(commands, func() {
		for i := range liveClients {
			l.startClient(i)
		}
	})
	return l
}

func (l *Live) startClient(id int) {
	count := 0
	var next func()
	next = func() {
		if l.Finished() {
			return
		}
		count++
		from := l.w.rand.IntN(liveCustomers)
		to := (from + 1 + l.w.rand.IntN(liveCustomers-1)) % liveCustomers
		tx := transfer(fmt.Sprintf("c%d-%d", id, count), accountName(from), accountName(to), int64(1+l.w.rand.IntN(100)))
		l.w.write(replica.Command{Post: &tx}, func(_ bool, err error) {
			if err == nil { // otherwise the account was short of money
				l.transfers++
				l.completed()
			}
			l.w.after(livePause, next)
		})
	}
	l.w.after(time.Duration(l.w.rand.Int64N(int64(livePause))), next)
}

// Finished reports whether the clients have stopped because of the limit.
func (l *Live) Finished() bool { return l.transfers >= liveLimit }

// Advance lets simulated time pass. An error means that a node found something
// impossible, which would be a bug in this project.
func (l *Live) Advance(d time.Duration) error {
	l.w.runUntil(d, func() bool { return false })
	return l.w.failure
}

// Elapsed returns the simulated time since the start.
func (l *Live) Elapsed() time.Duration { return l.w.now.Sub(time.Unix(0, 0)) }

// Nodes implements dashboard.Cluster.
func (l *Live) Nodes() []dashboard.Node {
	var nodes []dashboard.Node
	for _, id := range l.w.members {
		node := dashboard.Node{ID: id, CutOff: l.cut[id]}
		if r := l.w.nodes[id].replica; r != nil {
			st := r.Status()
			node.Up = true
			node.Role, node.Term, node.Leader = string(st.Role), st.Term, st.Leader
			node.CommitIndex, node.Applied = st.CommitIndex, st.Applied
			node.CustomerTotal = r.Ledger().CustomerTotal()
		}
		nodes = append(nodes, node)
	}
	return nodes
}

// Kill implements dashboard.Cluster.
func (l *Live) Kill(id int) error {
	if n := l.w.nodes[id]; n.replica != nil {
		l.w.powerCut(n)
	}
	return nil
}

// Restart implements dashboard.Cluster.
func (l *Live) Restart(id int) error {
	if n := l.w.nodes[id]; n.replica == nil {
		l.w.start(n)
	}
	return l.w.failure
}

// Partition implements dashboard.Cluster.
func (l *Live) Partition(ids []int) {
	l.cut = make(map[int]bool)
	for _, id := range ids {
		l.cut[id] = true
	}
	for _, a := range l.w.members {
		for _, b := range l.w.members {
			l.w.blocked[[2]int{a, b}] = l.cut[a] != l.cut[b]
		}
	}
}

// Heal implements dashboard.Cluster.
func (l *Live) Heal() { l.Partition(nil) }
