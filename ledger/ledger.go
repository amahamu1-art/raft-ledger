// Package ledger is an in-memory double-entry ledger.
//
// It is deterministic: the same calls in the same order always give the same
// state and the same errors. It uses no clocks and no randomness.
//
// A Ledger is not safe for concurrent use. The caller must do the locking.
package ledger

import (
	"crypto/sha256"
	"encoding/hex"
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
	if err := a.Validate(); err != nil {
		return false, err
	}
	if old, ok := l.accounts[a.ID]; ok {
		if old != a {
			return false, fmt.Errorf("account %q: %w", a.ID, ErrConflict)
		}
		return true, nil
	}
	l.accounts[a.ID] = a
	l.balances[a.ID] = 0
	return false, nil
}

// Post applies a transaction fully or not at all. Posting the same transaction
// again changes nothing and reports replayed.
func (l *Ledger) Post(tx Transaction) (replayed bool, err error) {
	if err := tx.Validate(); err != nil {
		return false, err
	}
	if old, ok := l.transactions[tx.ID]; ok {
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
			if _, exists := l.accounts[e.Account]; !exists {
				return false, fmt.Errorf("account %q: %w", e.Account, ErrUnknownAccount)
			}
			balance = l.balances[e.Account]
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
		if changed[e.Account] < 0 && !l.accounts[e.Account].AllowOverdraft {
			return false, fmt.Errorf("account %q: %w", e.Account, ErrInsufficientFunds)
		}
	}

	tx.Entries = slices.Clone(tx.Entries) // the caller may reuse its slice
	for id, balance := range changed {
		l.balances[id] = balance
	}
	l.transactions[tx.ID] = tx
	l.journal = append(l.journal, tx)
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

// Journal returns every transaction in the order it was applied.
func (l *Ledger) Journal() []Transaction { return slices.Clone(l.journal) }

// CustomerTotal adds up the accounts that cannot go below zero. Transfers
// between them never change it, so it shows at a glance that no money was lost.
func (l *Ledger) CustomerTotal() int64 {
	var total int64
	for id, a := range l.accounts {
		if !a.AllowOverdraft {
			total += l.balances[id]
		}
	}
	return total
}

// Digest is a fingerprint of the whole ledger. Two ledgers with the same digest
// have the same accounts, balances and journal.
func (l *Ledger) Digest() string {
	h := sha256.New()
	for _, id := range slices.Sorted(maps.Keys(l.accounts)) {
		fmt.Fprintf(h, "%q %t %d\n", id, l.accounts[id].AllowOverdraft, l.balances[id])
	}
	for _, tx := range l.journal {
		fmt.Fprintf(h, "%q\n", tx.ID)
		for _, e := range tx.Entries {
			fmt.Fprintf(h, " %q %s %d\n", e.Account, e.Side, e.Amount)
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Check rebuilds every balance from the journal and compares it with the
// stored one. An error means the ledger is corrupt.
func (l *Ledger) Check() error {
	rebuilt := make(map[string]int64)
	for _, tx := range l.journal {
		if err := tx.Validate(); err != nil {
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

// Validate runs the checks that do not depend on the ledger's state.
func (a Account) Validate() error { return checkID(a.ID) }

// Validate runs the checks that do not depend on the ledger's state.
func (tx Transaction) Validate() error {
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
