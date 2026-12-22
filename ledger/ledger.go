// Package ledger is an in-memory double-entry ledger.
//
// It is deterministic: the same calls in the same order always give the same
// state and the same errors. It uses no clocks and no randomness.
//
// A Ledger is not safe for concurrent use. The caller must do the locking.
package ledger

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"unicode/utf8"
)

// Callers test for these with errors.Is.
var (
	ErrInvalid           = errors.New("invalid request")
	ErrConflict          = errors.New("ID already used with different contents")
	ErrUnknownAccount    = errors.New("unknown account")
	ErrInsufficientFunds = errors.New("insufficient funds")
)

// These limits put an upper bound on the size of one request.
const (
	MaxIDLength = 128 // bytes
	MaxEntries  = 100 // per transaction
)

// Side says whether an entry takes money out of an account or puts it in.
type Side string

const (
	Debit  Side = "debit"  // lowers the balance
	Credit Side = "credit" // raises the balance
)

// Account describes an account. Its balance is kept separately.
type Account struct {
	ID             string `json:"id"`
	AllowOverdraft bool   `json:"allow_overdraft"`
}

// Entry is one line of a transaction. Amount is in the smallest unit of the
// currency, such as paise or cents, and is always positive.
type Entry struct {
	Account string `json:"account"`
	Side    Side   `json:"side"`
	Amount  int64  `json:"amount"`
}

// Transaction moves money between accounts. The client chooses the ID, so it
// can safely send the same transaction again if it never saw the reply.
type Transaction struct {
	ID      string  `json:"id"`
	Entries []Entry `json:"entries"`
}

// Ledger holds the journal and the state derived from it.
type Ledger struct {
	accounts     map[string]Account
	balances     map[string]int64
	transactions map[string]Transaction
	journal      []Transaction // every transaction, in the order it was applied
}

// New returns an empty ledger.
func New() *Ledger {
	return &Ledger{
		accounts:     make(map[string]Account),
		balances:     make(map[string]int64),
		transactions: make(map[string]Transaction),
	}
}

// CreateAccount adds an account with a zero balance. Creating the same account
// again changes nothing and reports replayed.
func (l *Ledger) CreateAccount(a Account) (replayed bool, err error) {
	b := l.Begin()
	replayed, err = b.CreateAccount(a)
	b.Commit()
	return replayed, err
}

// Post applies a transaction fully or not at all. Posting the same transaction
// again changes nothing and reports replayed.
func (l *Ledger) Post(tx Transaction) (replayed bool, err error) {
	b := l.Begin()
	replayed, err = b.Post(tx)
	b.Commit()
	return replayed, err
}

// Batch collects changes without touching the ledger until Commit. Each call
// sees the effects of the earlier calls in the same batch. This lets a caller
// save the changes to disk after checking them but before applying them.
type Batch struct {
	ledger *Ledger
	staged *Ledger // only what this batch adds or changes
}

// Begin starts a batch. The ledger must not change until the batch is
// committed or dropped.
func (l *Ledger) Begin() *Batch {
	return &Batch{ledger: l, staged: New()}
}

// Commit applies the whole batch to the ledger. It cannot fail.
func (b *Batch) Commit() {
	maps.Copy(b.ledger.accounts, b.staged.accounts)
	maps.Copy(b.ledger.balances, b.staged.balances)
	maps.Copy(b.ledger.transactions, b.staged.transactions)
	b.ledger.journal = append(b.ledger.journal, b.staged.journal...)
}

// lookup prefers the batch's own value over the ledger's.
func lookup[V any](staged, committed map[string]V, id string) (V, bool) {
	if v, ok := staged[id]; ok {
		return v, true
	}
	v, ok := committed[id]
	return v, ok
}

// CreateAccount is Ledger.CreateAccount, staged.
func (b *Batch) CreateAccount(a Account) (replayed bool, err error) {
	if err := checkID(a.ID); err != nil {
		return false, err
	}
	if old, ok := lookup(b.staged.accounts, b.ledger.accounts, a.ID); ok {
		if old != a {
			return false, fmt.Errorf("account %q: %w", a.ID, ErrConflict)
		}
		return true, nil
	}
	b.staged.accounts[a.ID] = a
	b.staged.balances[a.ID] = 0
	return false, nil
}

// Post is Ledger.Post, staged.
func (b *Batch) Post(tx Transaction) (replayed bool, err error) {
	if err := checkTransaction(tx); err != nil {
		return false, err
	}
	if old, ok := lookup(b.staged.transactions, b.ledger.transactions, tx.ID); ok {
		if !slices.Equal(old.Entries, tx.Entries) {
			return false, fmt.Errorf("transaction %q: %w", tx.ID, ErrConflict)
		}
		return true, nil
	}

	// Work out every new balance first. Nothing is written until all of them
	// are known to be allowed, so there is never anything to undo.
	changed := make(map[string]int64)
	for _, e := range tx.Entries {
		balance, ok := changed[e.Account]
		if !ok {
			balance, ok = lookup(b.staged.balances, b.ledger.balances, e.Account)
			if !ok {
				return false, fmt.Errorf("account %q: %w", e.Account, ErrUnknownAccount)
			}
		}
		balance, err := applyEntry(balance, e)
		if err != nil {
			return false, err
		}
		changed[e.Account] = balance
	}
	// Loop over the entries, not the map, so that the same account is always
	// named in the error when several are short of money.
	for _, e := range tx.Entries {
		account, _ := lookup(b.staged.accounts, b.ledger.accounts, e.Account)
		if changed[e.Account] < 0 && !account.AllowOverdraft {
			return false, fmt.Errorf("account %q: %w", e.Account, ErrInsufficientFunds)
		}
	}

	tx.Entries = slices.Clone(tx.Entries) // the caller may reuse its slice
	maps.Copy(b.staged.balances, changed)
	b.staged.transactions[tx.ID] = tx
	b.staged.journal = append(b.staged.journal, tx)
	return false, nil
}

// Balance returns an account and its current balance.
func (l *Ledger) Balance(id string) (Account, int64, error) {
	a, ok := l.accounts[id]
	if !ok {
		return Account{}, 0, fmt.Errorf("account %q: %w", id, ErrUnknownAccount)
	}
	return a, l.balances[id], nil
}

// Counts returns the number of accounts and transactions.
func (l *Ledger) Counts() (accounts, transactions int) {
	return len(l.accounts), len(l.journal)
}

// Check rebuilds every balance from the journal and compares it with the
// stored one. An error means the ledger is corrupt.
func (l *Ledger) Check() error {
	rebuilt := make(map[string]int64)
	for _, tx := range l.journal {
		if err := checkTransaction(tx); err != nil {
			return fmt.Errorf("journal: %w", err)
		}
		for _, e := range tx.Entries {
			balance, err := applyEntry(rebuilt[e.Account], e)
			if err != nil {
				return fmt.Errorf("journal: %w", err)
			}
			rebuilt[e.Account] = balance
		}
	}
	for id := range rebuilt {
		if _, ok := l.accounts[id]; !ok {
			return fmt.Errorf("journal uses account %q, which does not exist", id)
		}
	}
	for id, a := range l.accounts {
		if l.balances[id] != rebuilt[id] {
			return fmt.Errorf("account %q: stored balance %d, journal says %d", id, l.balances[id], rebuilt[id])
		}
		if rebuilt[id] < 0 && !a.AllowOverdraft {
			return fmt.Errorf("account %q: balance %d is below zero", id, rebuilt[id])
		}
	}
	return nil
}

func checkID(id string) error {
	if id == "" || len(id) > MaxIDLength || !utf8.ValidString(id) {
		return fmt.Errorf("%w: an ID must be 1 to %d bytes of valid UTF-8", ErrInvalid, MaxIDLength)
	}
	return nil
}

// checkTransaction runs the checks that do not depend on the ledger's state.
func checkTransaction(tx Transaction) error {
	if err := checkID(tx.ID); err != nil {
		return err
	}
	if len(tx.Entries) < 2 || len(tx.Entries) > MaxEntries {
		return fmt.Errorf("%w: a transaction needs 2 to %d entries", ErrInvalid, MaxEntries)
	}
	var debits, credits int64
	for _, e := range tx.Entries {
		if e.Amount <= 0 {
			return fmt.Errorf("%w: amounts must be positive", ErrInvalid)
		}
		total := &debits
		switch e.Side {
		case Debit:
		case Credit:
			total = &credits
		default:
			return fmt.Errorf("%w: side must be %q or %q", ErrInvalid, Debit, Credit)
		}
		if *total > math.MaxInt64-e.Amount {
			return fmt.Errorf("%w: total is too large", ErrInvalid)
		}
		*total += e.Amount
	}
	if debits != credits {
		return fmt.Errorf("%w: debits are %d but credits are %d", ErrInvalid, debits, credits)
	}
	return nil
}

// applyEntry returns the balance after one entry, or an error if the result
// does not fit in an int64. Go integers wrap around silently, which would
// invent or destroy money.
func applyEntry(balance int64, e Entry) (int64, error) {
	if e.Side == Credit {
		if balance > math.MaxInt64-e.Amount {
			return 0, fmt.Errorf("%w: balance of %q would be too large", ErrInvalid, e.Account)
		}
		return balance + e.Amount, nil
	}
	if balance < math.MinInt64+e.Amount {
		return 0, fmt.Errorf("%w: balance of %q would be too small", ErrInvalid, e.Account)
	}
	return balance - e.Amount, nil
}
