package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"raft-ledger/internal/simdisk"
	"raft-ledger/ledger"
	"raft-ledger/wal"
)

const logPath = "data/log"

func transfer(id, from, to string, amount int64) ledger.Transaction {
	return ledger.Transaction{ID: id, Entries: []ledger.Entry{
		{Account: from, Side: ledger.Debit, Amount: amount},
		{Account: to, Side: ledger.Credit, Amount: amount},
	}}
}

func mustOpen(t *testing.T, fs wal.FS, path string) *Store {
	t.Helper()
	s, err := Open(fs, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// history is a fixed list of writes. The amounts are powers of two, so alice's
// balance shows exactly which payments were applied.
func history() []command {
	commands := []command{
		{CreateAccount: &ledger.Account{ID: "bank", AllowOverdraft: true}},
		{CreateAccount: &ledger.Account{ID: "alice"}},
	}
	for i := range 6 {
		tx := transfer(fmt.Sprintf("t%d", i), "bank", "alice", 1<<i)
		commands = append(commands, command{Post: &tx})
	}
	return commands
}

// wantPrefix checks that the store holds exactly the first n writes of history.
func wantPrefix(t *testing.T, s *Store, n int) {
	t.Helper()
	accounts, transactions := s.Counts()
	if accounts != min(n, 2) || transactions != max(n-2, 0) {
		t.Fatalf("store has %d accounts and %d transactions, want the first %d writes", accounts, transactions, n)
	}
	if n >= 2 {
		if _, got, err := s.Balance("alice"); err != nil || got != 1<<(n-2)-1 {
			t.Fatalf("alice has %d, %v; want %d", got, err, 1<<(n-2)-1)
		}
	}
	if err := s.Check(); err != nil {
		t.Fatal(err)
	}
}

// Crash during every single disk operation, with every kind of damage. No
// acknowledged write may be lost, and retrying must finish the job exactly once.
func TestCrashDuringEveryDiskOperation(t *testing.T) {
	damages := map[string]simdisk.Damage{
		"lose all": simdisk.LoseAll, "keep half": simdisk.KeepHalf,
		"keep end": simdisk.KeepEnd, "keep all": simdisk.KeepAll,
	}
	for name, damage := range damages {
		t.Run(name, func(t *testing.T) {
			for op := 1; ; op++ {
				disk := simdisk.New()
				disk.CrashAt(op)
				acked := 0
				if s, err := Open(disk, logPath); err == nil {
					for _, c := range history() {
						if _, err := s.submit(c); err != nil {
							break
						}
						acked++
					}
					s.Close()
				}
				crashed := disk.Crashed()
				disk.Restart(damage)

				s := mustOpen(t, disk, logPath)
				accounts, transactions := s.Counts()
				survived := accounts + transactions
				// The write in progress was never acknowledged. It may survive or not.
				if survived < acked || survived > acked+1 {
					t.Fatalf("crash at operation %d: %d writes acknowledged, %d survived", op, acked, survived)
				}
				wantPrefix(t, s, survived)

				for i, c := range history() {
					replayed, err := s.submit(c)
					if err != nil {
						t.Fatalf("crash at operation %d: retry %d: %v", op, i, err)
					}
					if replayed != (i < survived) {
						t.Fatalf("crash at operation %d: retry %d: replayed = %v", op, i, replayed)
					}
				}
				wantPrefix(t, s, len(history()))
				if !crashed {
					return // op is past the end of the run, so every operation was covered
				}
			}
		})
	}
}

func TestFailedSyncStopsTheStore(t *testing.T) {
	disk := simdisk.New()
	s := mustOpen(t, disk, logPath)
	if _, err := s.CreateAccount(ledger.Account{ID: "a"}); err != nil {
		t.Fatal(err)
	}
	broken := errors.New("disk is broken")
	disk.FailSyncs(broken)
	if _, err := s.CreateAccount(ledger.Account{ID: "b"}); !errors.Is(err, ErrStopped) {
		t.Fatalf("error = %v, want ErrStopped", err)
	}
	disk.FailSyncs(nil)
	<-s.Stopped()
	if !errors.Is(s.Err(), broken) {
		t.Errorf("Err = %v, want %v", s.Err(), broken)
	}
	if _, err := s.CreateAccount(ledger.Account{ID: "c"}); !errors.Is(err, ErrStopped) {
		t.Errorf("error = %v, want ErrStopped", err)
	}
	if _, _, err := s.Balance("b"); !errors.Is(err, ledger.ErrUnknownAccount) {
		t.Errorf("a write that was not saved is visible: %v", err)
	}
}

func TestRejectedAndReplayedWritesAreNotLogged(t *testing.T) {
	disk := simdisk.New()
	s := mustOpen(t, disk, logPath)
	for _, c := range history() {
		if _, err := s.submit(c); err != nil {
			t.Fatal(err)
		}
	}
	before := disk.Syncs()
	if _, err := s.Post(transfer("big", "alice", "bank", 1000)); !errors.Is(err, ledger.ErrInsufficientFunds) {
		t.Errorf("error = %v, want ErrInsufficientFunds", err)
	}
	if replayed, err := s.submit(history()[3]); err != nil || !replayed {
		t.Errorf("submit = %v, %v; want a replay", replayed, err)
	}
	if got := disk.Syncs(); got != before {
		t.Errorf("%d extra fsyncs", got-before)
	}
}

func TestLogThatDoesNotFitTheLedgerIsRefused(t *testing.T) {
	tx := transfer("t", "nobody", "noone", 1)
	account := command{CreateAccount: &ledger.Account{ID: "a"}}
	unknown, _ := json.Marshal([]command{{Post: &tx}})
	twice, _ := json.Marshal([]command{account, account})
	for _, record := range []string{string(unknown), string(twice), `[{}]`, `[{"future_command":{}}]`, `garbage`} {
		disk := simdisk.New()
		log, _, err := wal.Open(disk, logPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := log.Append([]byte(record)); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(disk, logPath); err == nil || !strings.Contains(err.Error(), "record 0") {
			t.Errorf("record %s: error = %v, want one that names record 0", record, err)
		}
	}
}
