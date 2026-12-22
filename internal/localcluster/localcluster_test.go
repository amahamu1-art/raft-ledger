package localcluster

import (
	"context"
	"testing"
	"time"

	"raft-ledger/client"
	"raft-ledger/ledger"
)

func TestPartitionAndRestart(t *testing.T) {
	c, err := Start(3, t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()
	wait := func() int {
		t.Helper()
		leader, err := c.WaitForLeader(30 * time.Second)
		if err != nil {
			t.Fatalf("%v: %+v", err, c.Status())
		}
		return leader
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cl := client.New(c.Addrs(), 1)
	create := func(id string) {
		t.Helper()
		if _, err := cl.CreateAccount(ctx, ledger.Account{ID: id}); err != nil {
			t.Fatal(err)
		}
	}

	old := wait()
	create("a")
	c.Partition([]int{old})
	create("b") // succeeds only if the other two elect a new leader
	if now := Leader(c.Status()); now == old {
		t.Error("the cut-off node still leads the latest term")
	}
	c.Heal()
	wait()

	if err := c.Kill(old); err != nil {
		t.Fatal(err)
	}
	create("c")
	if err := c.Restart(old); err != nil {
		t.Fatal(err)
	}
	wait()
	for _, n := range c.Status() {
		if !n.Up || n.Accounts != 3 {
			t.Errorf("node %d: up %v with %d accounts, want 3", n.ID, n.Up, n.Accounts)
		}
	}
	if c.Kill(9) != ErrNoSuchNode || c.Restart(9) != ErrNoSuchNode {
		t.Error("an unknown node was accepted")
	}
}
