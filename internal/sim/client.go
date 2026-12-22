package sim

import (
	"errors"
	"fmt"
	"time"

	"raft-ledger/ledger"
	"raft-ledger/raft"
	"raft-ledger/replica"
)

type outcome string

const (
	succeeded outcome = "succeeded"
	refused   outcome = "refused" // insufficient funds
	unknown   outcome = "unknown" // it may have happened, or may still happen
)

// operation is one thing a client wants, over all its attempts.
type operation struct {
	client int
	read   bool

	// A read.
	account int
	balance int64

	// A transfer.
	from, to int
	amount   int64
	tx       ledger.Transaction

	start, end time.Time
	outcome    outcome
	applied    bool // whether a transfer is in the final journal
}

func transfer(id, from, to string, amount int64) ledger.Transaction {
	return ledger.Transaction{ID: id, Entries: []ledger.Entry{
		{Account: from, Side: ledger.Debit, Amount: amount},
		{Account: to, Side: ledger.Credit, Amount: amount},
	}}
}

// setUp creates the accounts and gives each its starting balance.
func (w *world) setUp(done func()) {
	commands := []replica.Command{{CreateAccount: &ledger.Account{ID: "bank", AllowOverdraft: true}}}
	for i := range accountCount {
		tx := transfer(fmt.Sprintf("deposit-%d", i), "bank", accountName(i), startBalance)
		commands = append(commands,
			replica.Command{CreateAccount: &ledger.Account{ID: accountName(i)}}, replica.Command{Post: &tx})
	}
	w.writeAll(commands, done)
}

// writeAll runs commands one after another. None may be refused.
func (w *world) writeAll(commands []replica.Command, done func()) {
	var next func()
	next = func() {
		if len(commands) == 0 {
			done()
			return
		}
		c := commands[0]
		commands = commands[1:]
		w.write(c, func(_ bool, err error) {
			if err != nil {
				w.fail("setup: %w", err)
				return
			}
			next()
		})
	}
	next()
}

// startClient runs one operation after another until the run is closing.
func (w *world) startClient(id int) {
	count := 0
	var next func()
	next = func() {
		if w.closing {
			w.running--
			return
		}
		count++
		op := &operation{client: id, start: w.now}
		w.ops = append(w.ops, op)
		finish := func(o outcome) {
			op.outcome, op.end = o, w.now
			w.trace("client %d operation %d %s %d", id, count, o, op.balance)
			switch {
			case o == unknown:
				w.report.Unknown++
			case op.read:
				w.report.Reads++
			case o == refused:
				w.report.Refused++
			default:
				w.report.Transfers++
			}
			w.after(time.Duration(w.rand.IntN(100))*time.Millisecond, next)
		}

		if w.rand.IntN(3) == 0 {
			op.read, op.account = true, w.rand.IntN(accountCount)
			w.read(op.account, func(balance int64) {
				op.balance = balance
				finish(succeeded)
			})
			return
		}
		op.from = w.rand.IntN(accountCount)
		op.to = (op.from + 1 + w.rand.IntN(accountCount-1)) % accountCount
		op.amount = int64(1 + w.rand.IntN(80))
		op.tx = transfer(fmt.Sprintf("c%d-%d", id, count), accountName(op.from), accountName(op.to), op.amount)
		w.write(replica.Command{Post: &op.tx}, func(mayStillHappen bool, err error) {
			switch {
			case err == nil:
				finish(succeeded)
			case !errors.Is(err, ledger.ErrInsufficientFunds):
				w.fail("client %d: %w", id, err)
			case mayStillHappen:
				// An earlier attempt timed out. It may be on its way still, and
				// be accepted once the account has more money.
				finish(unknown)
			default:
				finish(refused)
			}
		})
	}
	w.after(time.Duration(w.rand.IntN(100))*time.Millisecond, next)
}

// attempts calls try on random nodes until one gives a final answer. try must
// call its last argument once, with final = false if another node should be
// asked. timedOut tells finish whether any attempt was left without an answer.
func (w *world) attempts(try func(n *node, answer func(final bool, finish func(timedOut bool)))) {
	timedOut := false
	var attempt func()
	attempt = func() {
		answered := false
		n := w.target
		if n == nil {
			n = w.nodes[w.members[w.rand.IntN(len(w.members))]]
		}
		w.after(attemptTimeout, func() {
			if !answered {
				answered, timedOut = true, true
				w.target = nil
				attempt()
			}
		})
		answer := func(final bool, finish func(bool)) {
			w.travel(func() {
				if answered {
					return
				}
				answered = true
				if final {
					if w.sticky {
						w.target = n
					}
					finish(timedOut)
				} else {
					w.target = nil
					w.after(20*time.Millisecond, attempt)
				}
			})
		}
		w.travel(func() {
			if n.replica == nil {
				answer(false, nil) // connection refused
				return
			}
			try(n, answer)
		})
	}
	attempt()
}

func (w *world) write(c replica.Command, done func(mayStillHappen bool, err error)) {
	w.attempts(func(n *node, answer func(bool, func(bool))) {
		w.act(n, func(r *replica.Replica) error {
			return r.Write([]replica.Write{{Command: c, Done: func(res replica.Result) {
				retry := errors.Is(res.Err, replica.ErrNotLeader) || errors.Is(res.Err, replica.ErrLost)
				answer(!retry, func(timedOut bool) { done(timedOut, res.Err) })
			}}})
		})
	})
}

func (w *world) read(account int, done func(balance int64)) {
	w.attempts(func(n *node, answer func(bool, func(bool))) {
		w.act(n, func(r *replica.Replica) error {
			reply := func(err error) {
				if err != nil {
					answer(false, nil)
					return
				}
				_, balance, err := r.Ledger().Balance(accountName(account))
				if err != nil && w.cfg.SkipReadIndex {
					answer(false, nil) // a new leader that has applied little yet
					return
				}
				if err != nil {
					// Impossible after an honest read: the accounts were
					// created before the clients started.
					w.fail("read on node %d: %w", n.id, err)
					return
				}
				answer(true, func(bool) { done(balance) })
			}
			if w.cfg.SkipReadIndex {
				if r.Status().Role != raft.Leader {
					reply(replica.ErrNotLeader)
				} else {
					reply(nil)
				}
				return nil
			}
			return r.Read(reply)
		})
	})
}
