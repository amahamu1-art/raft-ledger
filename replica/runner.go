package replica

import (
	"context"
	"errors"
	"sync"
	"time"

	"raft-ledger/ledger"
	"raft-ledger/raft"
)

var (
	// ErrTimeout means that the outcome is unknown. The command may have been
	// applied, or may still be. Sending it again with the same ID is safe.
	ErrTimeout = errors.New("timed out; the request may or may not have been applied, send it again with the same ID")
	// ErrStopped means that this replica is shutting down. The outcome of a
	// write is unknown, as for ErrTimeout.
	ErrStopped = errors.New("replica has stopped; send the request to another one with the same ID")
)

const tickInterval = 10 * time.Millisecond

// Runner runs a Replica in one goroutine. It is safe for concurrent use.
type Runner struct {
	replica  *Replica
	maxBatch int

	inbox  chan raft.Message
	writes chan Write
	reads  chan func(error)
	calls  chan func()

	quit     chan struct{}
	quitOnce sync.Once
	stopped  chan struct{} // closed when the goroutine has ended
	err      error         // why it ended by itself; read only after stopped
}

// Run starts a replica. Up to maxBatch waiting writes share one fsync.
func Run(cfg raft.Config, maxBatch int) (*Runner, error) {
	replica, err := New(cfg)
	if err != nil {
		return nil, err
	}
	r := &Runner{
		replica:  replica,
		maxBatch: min(max(maxBatch, 1), raft.MaxProposal),
		inbox:    make(chan raft.Message, 1024),
		writes:   make(chan Write),
		reads:    make(chan func(error)),
		calls:    make(chan func()),
		quit:     make(chan struct{}),
		stopped:  make(chan struct{}),
	}
	go r.run()
	return r, nil
}

func (r *Runner) run() {
	defer close(r.stopped)
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		var err error
		select {
		case <-r.quit:
			return
		case m := <-r.inbox:
			err = r.replica.Step(m)
		case w := <-r.writes:
			err = r.replica.Write(waiting(w, r.writes, r.maxBatch))
		case done := <-r.reads:
			// One round of heartbeats serves every read that is waiting.
			group := waiting(done, r.reads, 1024)
			err = r.replica.Read(func(err error) {
				for _, done := range group {
					done(err)
				}
			})
		case f := <-r.calls:
			f()
		case <-ticker.C:
			// A slow fsync can hold up this loop. Look at the messages that
			// arrived meanwhile first, or a waiting heartbeat would be missed
			// and start a needless election.
			for n := len(r.inbox); n > 0 && err == nil; n-- {
				err = r.replica.Step(<-r.inbox)
			}
			if err == nil {
				err = r.replica.Tick()
			}
		}
		if err != nil {
			r.err = err
			return
		}
	}
}

// waiting returns first and whatever else is in the channel right now. It never
// waits for more, so a lone client is not slowed down.
func waiting[T any](first T, more <-chan T, limit int) []T {
	group := []T{first}
	for len(group) < limit {
		select {
		case next := <-more:
			group = append(group, next)
		default:
			return group
		}
	}
	return group
}

// Deliver hands over a message from another replica. It drops the message if
// the replica cannot keep up, which Raft allows.
func (r *Runner) Deliver(m raft.Message) {
	select {
	case r.inbox <- m:
	default:
	}
}

// Write runs a command and waits until it is committed and applied.
func (r *Runner) Write(ctx context.Context, c Command) (replayed bool, err error) {
	result := make(chan Result, 1) // buffered, so a late result blocks nobody
	w := Write{Command: c, Done: func(res Result) { result <- res }}
	select {
	case r.writes <- w:
	case <-ctx.Done():
		return false, ErrTimeout
	case <-r.stopped:
		return false, ErrStopped
	}
	select {
	case res := <-result:
		return res.Replayed, res.Err
	case <-ctx.Done():
		return false, ErrTimeout
	case <-r.stopped:
		return false, ErrStopped
	}
}

// Balance returns an account's balance, including every write that finished
// before the call.
func (r *Runner) Balance(ctx context.Context, id string) (ledger.Account, int64, error) {
	type answer struct {
		account ledger.Account
		balance int64
		err     error
	}
	result := make(chan answer, 1)
	done := func(err error) { // runs in the replica's goroutine, so it may use the ledger
		a := answer{err: err}
		if err == nil {
			a.account, a.balance, a.err = r.replica.Ledger().Balance(id)
		}
		result <- a
	}
	select {
	case r.reads <- done:
	case <-ctx.Done():
		return ledger.Account{}, 0, ErrTimeout
	case <-r.stopped:
		return ledger.Account{}, 0, ErrStopped
	}
	select {
	case a := <-result:
		return a.account, a.balance, a.err
	case <-ctx.Done():
		return ledger.Account{}, 0, ErrTimeout
	case <-r.stopped:
		return ledger.Account{}, 0, ErrStopped
	}
}

// Local runs f in the replica's goroutine and waits for it. What f sees is this
// replica's own state, which may be behind the leader's.
func (r *Runner) Local(f func(*Replica)) error {
	finished := make(chan struct{})
	select {
	case r.calls <- func() { f(r.replica); close(finished) }:
		<-finished
		return nil
	case <-r.stopped:
		return ErrStopped
	}
}

// Stopped is closed when the replica has stopped.
func (r *Runner) Stopped() <-chan struct{} { return r.stopped }

// Err returns the error that stopped the replica, or nil if Stop did. Call it
// only after Stopped is closed.
func (r *Runner) Err() error { return r.err }

// Stop ends the goroutine without any cleanup. For the rest of the cluster this
// is the same as a crash.
func (r *Runner) Stop() {
	r.quitOnce.Do(func() { close(r.quit) })
	<-r.stopped
}
