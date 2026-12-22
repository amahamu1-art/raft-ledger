// Package replica joins Raft and the ledger. Raft puts all commands in one
// order, and every replica applies them in that order to its own ledger, so all
// ledgers end up the same.
package replica

import (
	"encoding/json"
	"errors"
	"fmt"

	"raft-ledger/ledger"
	"raft-ledger/raft"
)

var (
	// ErrNotLeader means that nothing was done. Ask the leader instead.
	ErrNotLeader = raft.ErrNotLeader
	// ErrLost means that another leader took over and the command was dropped.
	// It is safe to send it again.
	ErrLost = errors.New("leadership changed and the request was dropped; send it again with the same ID")
)

// Command is one change to the ledger. Exactly one field is set.
type Command struct {
	CreateAccount *ledger.Account     `json:"create_account,omitempty"`
	Post          *ledger.Transaction `json:"post,omitempty"`
}

// Validate runs the checks that do not depend on the ledger's state. They also
// keep a command below raft.MaxCommandSize.
func (c Command) Validate() error {
	switch {
	case c.CreateAccount != nil && c.Post == nil:
		return c.CreateAccount.Validate()
	case c.Post != nil && c.CreateAccount == nil:
		return c.Post.Validate()
	}
	return fmt.Errorf("%w: a command must do exactly one thing", ledger.ErrInvalid)
}

func (c Command) apply(l *ledger.Ledger) Result {
	var r Result
	if c.CreateAccount != nil {
		r.Replayed, r.Err = l.CreateAccount(*c.CreateAccount)
	} else {
		r.Replayed, r.Err = l.Post(*c.Post)
	}
	return r
}

// Result is the outcome of a command. A refusal, such as an overdraft, is a
// result like any other: every replica comes to the same one.
type Result struct {
	Replayed bool
	Err      error
}

// Write is a command and what to do with its result.
type Write struct {
	Command Command
	Done    func(Result) // called at most once; must not call the replica
}

// Replica is one copy of the ledger. Like raft.Node, it acts only when called
// and is not safe for concurrent use. Runner adds a goroutine around it.
type Replica struct {
	node    *raft.Node
	ledger  *ledger.Ledger
	applied uint64
	pending map[uint64]pendingWrite // by log index
	err     error
}

type pendingWrite struct {
	term uint64
	done func(Result)
}

// New starts a replica. It sets cfg.Apply. The ledger starts empty and is
// rebuilt as Raft delivers the log again.
func New(cfg raft.Config) (*Replica, error) {
	r := &Replica{ledger: ledger.New(), pending: make(map[uint64]pendingWrite)}
	cfg.Apply = r.apply
	node, err := raft.NewNode(cfg)
	if err != nil {
		return nil, err
	}
	r.node = node
	return r, nil
}

// Step handles a message from another replica. After an error from any method
// the replica is unusable and the process should exit.
func (r *Replica) Step(m raft.Message) error { return r.check(r.node.Step(m)) }

// Tick lets the replica act on the passing of time.
func (r *Replica) Tick() error { return r.check(r.node.Tick()) }

func (r *Replica) check(err error) error {
	if r.err != nil {
		return r.err
	}
	return err
}

// Write proposes up to raft.MaxProposal commands together. Each Done is called
// once its command has been committed and applied. If this replica is cut off,
// that may never happen, so callers need a timeout. After a timeout the outcome
// is unknown.
func (r *Replica) Write(writes []Write) error {
	status := r.node.Status()
	var commands [][]byte
	for _, w := range writes {
		if status.Role != raft.Leader {
			w.Done(Result{Err: ErrNotLeader})
			continue
		}
		if err := w.Command.Validate(); err != nil {
			w.Done(Result{Err: err})
			continue
		}
		data, err := json.Marshal(w.Command)
		if err != nil {
			return err
		}
		commands = append(commands, data)

		// Note who is waiting before proposing. In a cluster of one, Propose
		// also commits and applies.
		index := status.LastIndex + uint64(len(commands))
		if old, ok := r.pending[index]; ok {
			old.done(Result{Err: ErrLost}) // from an earlier time as leader
		}
		r.pending[index] = pendingWrite{term: status.Term, done: w.Done}
	}
	if len(commands) == 0 {
		return nil
	}
	_, _, err := r.node.Propose(commands...)
	return r.check(err)
}

// Read calls done(nil) at a moment when Ledger is up to date: it has every write
// that finished before Read was called. Otherwise it passes an error. Like
// Write, it may never finish if this replica is cut off.
func (r *Replica) Read(done func(error)) error {
	err := r.node.Read(func(ok bool) {
		if ok {
			done(nil)
		} else {
			done(ErrLost)
		}
	})
	if errors.Is(err, raft.ErrNotLeader) {
		done(ErrNotLeader)
		return nil
	}
	return r.check(err)
}

// apply runs a committed command. This is where balances and duplicate IDs are
// checked: only here is the order of all commands final.
func (r *Replica) apply(index uint64, e raft.Entry) {
	r.applied = index
	var result Result
	if len(e.Command) > 0 { // otherwise it is a new leader's no-op
		var c Command
		if err := json.Unmarshal(e.Command, &c); err != nil {
			r.err = fmt.Errorf("log entry %d: %w", index, err)
			return
		}
		if (c.CreateAccount == nil) == (c.Post == nil) {
			r.err = fmt.Errorf("log entry %d: unknown command", index)
			return
		}
		result = c.apply(r.ledger)
	}
	w, ok := r.pending[index]
	if !ok {
		return
	}
	delete(r.pending, index)
	if w.term != e.Term {
		result = Result{Err: ErrLost} // someone else's command is at this index
	}
	w.done(result)
}

// Ledger returns this replica's own ledger, which may be behind. For an up to
// date answer, use it inside Read's done.
func (r *Replica) Ledger() *ledger.Ledger { return r.ledger }

// Status describes a replica.
type Status struct {
	raft.Status
	Applied uint64
}

// Status returns the current status.
func (r *Replica) Status() Status {
	return Status{Status: r.node.Status(), Applied: r.applied}
}
