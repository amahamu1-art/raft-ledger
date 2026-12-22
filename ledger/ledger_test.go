package ledger

import (
	"errors"
	"math"
	"strings"
	"testing"
)

// newTestLedger has "bank" (may go negative), "alice" with 100, and "bob" with 0.
func newTestLedger(t *testing.T) *Ledger {
	t.Helper()
	l := New()
	for _, a := range []Account{{ID: "bank", AllowOverdraft: true}, {ID: "alice"}, {ID: "bob"}} {
		if _, err := l.CreateAccount(a); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := l.Post(transfer("seed", "bank", "alice", 100)); err != nil {
		t.Fatal(err)
	}
	return l
}

func transfer(id, from, to string, amount int64) Transaction {
	return Transaction{ID: id, Entries: []Entry{
		{Account: from, Side: Debit, Amount: amount},
		{Account: to, Side: Credit, Amount: amount},
	}}
}

func wantBalance(t *testing.T, l *Ledger, id string, want int64) {
	t.Helper()
	_, got, err := l.Balance(id)
	if err != nil || got != want {
		t.Errorf("balance of %s = %d, %v; want %d", id, got, err, want)
	}
}

func TestPostMovesMoney(t *testing.T) {
	l := newTestLedger(t)
	replayed, err := l.Post(transfer("t1", "alice", "bob", 30))
	if err != nil || replayed {
		t.Fatalf("Post = %v, %v", replayed, err)
	}
	wantBalance(t, l, "bank", -100)
	wantBalance(t, l, "alice", 70)
	wantBalance(t, l, "bob", 30)
	if err := l.Check(); err != nil {
		t.Error(err)
	}
}

func TestReplayIsANoOp(t *testing.T) {
	l := newTestLedger(t)
	tx := transfer("t1", "alice", "bob", 80)
	if _, err := l.Post(tx); err != nil {
		t.Fatal(err)
	}
	// Alice has only 20 left, so applying this again would fail.
	replayed, err := l.Post(tx)
	if err != nil || !replayed {
		t.Fatalf("Post = %v, %v; want a replay", replayed, err)
	}
	wantBalance(t, l, "bob", 80)

	replayed, err = l.CreateAccount(Account{ID: "bob"})
	if err != nil || !replayed {
		t.Fatalf("CreateAccount = %v, %v; want a replay", replayed, err)
	}
	wantBalance(t, l, "bob", 80)
}

func TestReusedIDIsAConflict(t *testing.T) {
	l := newTestLedger(t)
	if _, err := l.Post(transfer("seed", "bank", "alice", 101)); !errors.Is(err, ErrConflict) {
		t.Errorf("Post error = %v, want ErrConflict", err)
	}
	if _, err := l.CreateAccount(Account{ID: "bob", AllowOverdraft: true}); !errors.Is(err, ErrConflict) {
		t.Errorf("CreateAccount error = %v, want ErrConflict", err)
	}
	wantBalance(t, l, "alice", 100)
}

func TestRejectedTransactionChangesNothing(t *testing.T) {
	entries := func(e ...Entry) Transaction { return Transaction{ID: "bad", Entries: e} }
	tooMany := Transaction{ID: "bad"}
	for range MaxEntries/2 + 1 {
		tooMany.Entries = append(tooMany.Entries, transfer("", "bank", "bob", 1).Entries...)
	}
	tests := []struct {
		name string
		tx   Transaction
		want error
	}{
		{"overdraft", transfer("bad", "alice", "bob", 101), ErrInsufficientFunds},
		// Bob's entry is valid by itself. It must not survive alice's failure.
		{"overdraft in last entry", entries(Entry{"bob", Credit, 101}, Entry{"alice", Debit, 101}), ErrInsufficientFunds},
		{"unknown account", transfer("bad", "alice", "nobody", 1), ErrUnknownAccount},
		{"no ID", transfer("", "alice", "bob", 1), ErrInvalid},
		{"long ID", transfer(strings.Repeat("x", MaxIDLength+1), "alice", "bob", 1), ErrInvalid},
		{"bad UTF-8", transfer("\xff", "alice", "bob", 1), ErrInvalid},
		{"no entries", entries(), ErrInvalid},
		{"one entry", entries(Entry{"alice", Credit, 1}), ErrInvalid},
		{"too many entries", tooMany, ErrInvalid},
		{"zero amount", transfer("bad", "alice", "bob", 0), ErrInvalid},
		{"negative amount", transfer("bad", "alice", "bob", -5), ErrInvalid},
		{"unknown side", entries(Entry{"alice", "sideways", 1}, Entry{"bob", Credit, 1}), ErrInvalid},
		{"unbalanced", entries(Entry{"alice", Debit, 1}, Entry{"bob", Credit, 2}), ErrInvalid},
		{"balance overflow", transfer("bad", "bank", "alice", math.MaxInt64), ErrInvalid},
		{"total overflow", entries(
			Entry{"bank", Debit, math.MaxInt64}, Entry{"bank", Debit, math.MaxInt64},
			Entry{"bob", Credit, math.MaxInt64}, Entry{"bob", Credit, math.MaxInt64}), ErrInvalid},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newTestLedger(t)
			if _, err := l.Post(tt.tx); !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want %v", err, tt.want)
			}
			wantBalance(t, l, "bank", -100)
			wantBalance(t, l, "alice", 100)
			wantBalance(t, l, "bob", 0)
			if _, n := l.Counts(); n != 1 {
				t.Errorf("journal has %d transactions, want 1", n)
			}
			if err := l.Check(); err != nil {
				t.Error(err)
			}
		})
	}
}

// Only the final balance matters, not the order of entries inside a transaction.
func TestSameAccountTwice(t *testing.T) {
	l := newTestLedger(t)
	_, err := l.Post(Transaction{ID: "t1", Entries: []Entry{
		{"alice", Debit, 150}, {"alice", Credit, 60}, {"bob", Credit, 90},
	}})
	if err != nil {
		t.Fatal(err)
	}
	wantBalance(t, l, "alice", 10)
	wantBalance(t, l, "bob", 90)
}

func TestLedgerCopiesEntries(t *testing.T) {
	l := newTestLedger(t)
	tx := transfer("t1", "alice", "bob", 10)
	if _, err := l.Post(tx); err != nil {
		t.Fatal(err)
	}
	tx.Entries[0].Amount = 99
	if err := l.Check(); err != nil {
		t.Errorf("changing the caller's slice changed the journal: %v", err)
	}
}

func TestCheckFindsWrongBalance(t *testing.T) {
	l := newTestLedger(t)
	l.balances["alice"]++
	if l.Check() == nil {
		t.Error("Check missed an invented unit of money")
	}
}

func TestBatch(t *testing.T) {
	l := newTestLedger(t)
	b := l.Begin()
	if _, err := b.CreateAccount(Account{ID: "carol"}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Post(transfer("t1", "alice", "carol", 70)); err != nil {
		t.Fatal(err)
	}
	// The batch sees its own changes: alice has 30 left and t1 is taken.
	if _, err := b.Post(transfer("t2", "alice", "bob", 31)); !errors.Is(err, ErrInsufficientFunds) {
		t.Errorf("error = %v, want ErrInsufficientFunds", err)
	}
	if replayed, err := b.Post(transfer("t1", "alice", "carol", 70)); err != nil || !replayed {
		t.Errorf("Post = %v, %v; want a replay", replayed, err)
	}
	// The ledger sees nothing until Commit.
	wantBalance(t, l, "alice", 100)
	if _, _, err := l.Balance("carol"); !errors.Is(err, ErrUnknownAccount) {
		t.Errorf("error = %v, want ErrUnknownAccount", err)
	}
	b.Commit()
	wantBalance(t, l, "alice", 30)
	wantBalance(t, l, "carol", 70)
	if err := l.Check(); err != nil {
		t.Error(err)
	}
}
