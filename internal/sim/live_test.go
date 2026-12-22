package sim

import (
	"testing"
	"time"
)

func TestLive(t *testing.T) {
	transfers := 0
	l := NewLive(1, func() { transfers++ })
	advance := func(d time.Duration) {
		t.Helper()
		if err := l.Advance(d); err != nil {
			t.Fatal(err)
		}
		for _, n := range l.Nodes() {
			if transfers > 0 && n.Up && n.Applied > 100 && n.CustomerTotal != LiveTotal {
				t.Fatalf("node %d holds %d, want %d", n.ID, n.CustomerTotal, LiveTotal)
			}
		}
	}
	// progress lets time pass and checks that transfers complete.
	progress := func(when string) {
		t.Helper()
		before := transfers
		advance(5 * time.Second)
		if transfers < before+100 {
			t.Errorf("%s: only %d transfers in 5 seconds", when, transfers-before)
		}
	}
	leader := func() int {
		id, term := 0, uint64(0)
		for _, n := range l.Nodes() {
			if n.Up && n.Role == "leader" && n.Term > term {
				id, term = n.ID, n.Term
			}
		}
		return id
	}

	progress("start")
	killed := leader()
	l.Kill(killed)
	progress("leader killed")
	if err := l.Restart(killed); err != nil {
		t.Fatal(err)
	}
	old := leader()
	l.Partition([]int{old, old%liveNodes + 1})
	progress("leader cut off")
	if leader() == old {
		t.Error("no new leader during the partition")
	}
	l.Heal()
	progress("healed")

	// With three nodes down nothing may be confirmed.
	for _, id := range []int{1, 2, 3} {
		l.Kill(id)
	}
	advance(time.Second) // replies on their way may still arrive
	before := transfers
	advance(5 * time.Second)
	if transfers != before {
		t.Error("transfers completed without a majority")
	}
	for _, id := range []int{4, 5} {
		l.Kill(id)
	}
	advance(time.Second)
	for _, id := range l.w.members {
		if err := l.Restart(id); err != nil {
			t.Fatal(err)
		}
	}
	progress("everything restarted")

	for !l.Finished() {
		advance(10 * time.Second)
	}
	before = transfers
	advance(10 * time.Second)
	if transfers > before+liveClients {
		t.Error("the clients did not stop at the limit")
	}
}
