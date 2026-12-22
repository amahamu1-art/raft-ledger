package sim

import (
	"flag"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

var (
	seedFlag  = flag.Int64("seed", -1, "run only this seed")
	seedsFlag = flag.Int("seeds", 20, "how many seeds to run")
	longFlag  = flag.Bool("long", false, "simulate 120 seconds per seed instead of 40")
)

// balances is the state of the model: a ledger so simple that it is obviously
// right. The cluster must behave like it.
type balances [accountCount]int64

var model = porcupine.Model{
	Init: func() any {
		var b balances
		for i := range b {
			b[i] = startBalance
		}
		return b
	},
	Step: func(state, input, _ any) (bool, any) {
		b, op := state.(balances), input.(*operation)
		if op.read {
			return b[op.account] == op.balance, b
		}
		enough := b[op.from] >= op.amount
		if op.outcome == refused {
			return !enough, b
		}
		if !enough {
			return false, b
		}
		b[op.from] -= op.amount
		b[op.to] += op.amount
		return true, b
	},
}

// checkLinearizable asks whether the operations can be put in one order that
// explains every answer, where each one takes effect between its start and end.
//
// If a client never learned the outcome, the transfer may or may not have
// happened. The final journal tells which. If it is not there, it had no effect
// and is left out, and then no answer may depend on it. If it is there, it took
// effect at some unknown time after its start.
func checkLinearizable(history []*operation) error {
	var ops []porcupine.Operation
	for _, op := range history {
		end := op.end.UnixNano()
		if op.outcome == unknown {
			if !op.applied {
				continue
			}
			end = math.MaxInt64
		}
		ops = append(ops, porcupine.Operation{ClientId: op.client, Input: op, Call: op.start.UnixNano(), Return: end})
	}
	switch porcupine.CheckOperationsTimeout(model, ops, time.Minute) {
	case porcupine.Ok:
		return nil
	case porcupine.Illegal:
		return fmt.Errorf("the history of %d operations is not linearizable", len(ops))
	}
	return fmt.Errorf("the linearizability check of %d operations did not finish", len(ops))
}

func runAndCheck(cfg Config) (Report, error) {
	report, err := Run(cfg)
	if err == nil {
		err = checkLinearizable(report.history)
	}
	return report, err
}

func config(seed uint64) Config {
	cfg := Config{Seed: seed, Nodes: 5, Clients: 6, Duration: 40 * time.Second}
	if seed%4 == 3 {
		cfg.Nodes = 3
	}
	if *longFlag {
		cfg.Duration = 120 * time.Second
	}
	return cfg
}

// Every promise of the ledger must hold whatever goes wrong. To replay a failure:
//
//	go test ./internal/sim -run TestFaults -seed 17 -v
//
// Add -long if the failing run had it.
func TestFaults(t *testing.T) {
	first, last := 0, *seedsFlag-1
	if *seedFlag >= 0 {
		first, last = int(*seedFlag), int(*seedFlag)
	}
	for seed := first; seed <= last; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			r, err := runAndCheck(config(uint64(seed)))
			t.Logf("seed %d: %d transfers, %d refused, %d reads, %d unknown; %d crashes, %d partitions, %d leaders",
				seed, r.Transfers, r.Refused, r.Reads, r.Unknown, r.Crashes, r.Partitions, r.Leaders)
			if err != nil {
				t.Errorf("seed %d: %v", seed, err)
			}
			if r.Transfers < 20 || r.Reads < 20 || r.Crashes+r.Partitions == 0 {
				t.Errorf("seed %d tested too little", seed)
			}
		})
	}
}

// Nodes crash and return many times a second, often in the middle of an
// election. Little gets done, but nothing may go wrong.
func TestCrashStorm(t *testing.T) {
	for seed := range *seedsFlag {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			cfg := config(uint64(seed))
			cfg.CrashStorm = true
			if r, err := runAndCheck(cfg); err != nil || r.Crashes < 100 {
				t.Errorf("seed %d: %d crashes, %v", seed, r.Crashes, err)
			}
		})
	}
}

// Seeds that once found a bug.
func TestRegressions(t *testing.T) {
	for name, cfg := range map[string]Config{
		// Stale reads; see TestRefusalOfOldTermConfirmsNothing in package raft.
		"old refusal confirms a read": {Seed: 144, Nodes: 5, Clients: 6, Duration: 120 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := runAndCheck(cfg); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestSameSeedSameRun(t *testing.T) {
	a, errA := Run(config(1))
	b, errB := Run(config(1))
	if errA != nil || errB != nil {
		t.Fatal(errA, errB)
	}
	if a.Trace != b.Trace {
		t.Errorf("two runs of one seed differ: %x and %x", a.Trace, b.Trace)
	}
	c, err := Run(config(2))
	if err != nil {
		t.Fatal(err)
	}
	if a.Trace == c.Trace {
		t.Error("different seeds gave the same run")
	}
}

// Tests that never fail prove nothing. Break one safety rule at a time and make
// sure that some run notices.
func TestBrokenRulesAreCaught(t *testing.T) {
	for name, breakRule := range map[string]func(*Config){
		"skip fsync":             func(c *Config) { c.SkipFsync = true },
		"skip saving the vote":   func(c *Config) { c.SkipVoteSave, c.CrashStorm = true, true },
		"read without ReadIndex": func(c *Config) { c.SkipReadIndex = true },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for seed := range 300 {
				cfg := config(uint64(seed))
				breakRule(&cfg)
				if _, err := runAndCheck(cfg); err != nil {
					t.Logf("caught with seed %d: %v", seed, err)
					return
				}
			}
			t.Error("no run noticed")
		})
	}
}
