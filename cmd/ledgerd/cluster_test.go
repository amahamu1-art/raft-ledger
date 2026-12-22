package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"raft-ledger/client"
	"raft-ledger/ledger"
	"raft-ledger/server"
)

func TestParsePeers(t *testing.T) {
	got, err := parsePeers("1=a:1,2=b:2")
	if err != nil || len(got) != 2 || got[1] != "a:1" || got[2] != "b:2" {
		t.Errorf("parsePeers = %v, %v", got, err)
	}
	for _, bad := range []string{"", "1", "1=a", "0=a:1", "x=a:1", "1=a:1,1=b:2"} {
		if _, err := parsePeers(bad); err == nil {
			t.Errorf("parsePeers(%q) was accepted", bad)
		}
	}
}

// processes runs real ledgerd processes.
type processes struct {
	t       *testing.T
	binary  string
	dir     string
	members map[int]string
	peers   string
	running map[int]*exec.Cmd
}

func startProcesses(t *testing.T, n int) *processes {
	t.Helper()
	p := &processes{t: t, dir: t.TempDir(), members: make(map[int]string), running: make(map[int]*exec.Cmd)}
	p.binary = filepath.Join(p.dir, "ledgerd")
	if out, err := exec.Command("go", "build", "-o", p.binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	var list []string
	for id := 1; id <= n; id++ {
		l, err := net.Listen("tcp", "127.0.0.1:0") // finds a free port
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		p.members[id] = l.Addr().String()
		list = append(list, fmt.Sprintf("%d=%s", id, l.Addr()))
	}
	p.peers = strings.Join(list, ",")
	return p
}

func (p *processes) start(id int) {
	cmd := exec.Command(p.binary, "-id", fmt.Sprint(id), "-peers", p.peers, "-data", filepath.Join(p.dir, fmt.Sprint(id)))
	cmd.Stderr = p.t.Output()
	if err := cmd.Start(); err != nil {
		p.t.Fatal(err)
	}
	p.running[id] = cmd
	p.t.Cleanup(func() { p.kill(id) })
}

// kill sends SIGKILL: the process gets no chance to clean up.
func (p *processes) kill(id int) {
	if cmd := p.running[id]; cmd != nil {
		cmd.Process.Kill()
		cmd.Wait()
		delete(p.running, id)
	}
}

func (p *processes) get(id int, path string, reply any) error {
	resp, err := http.Get("http://" + p.members[id] + path)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("node %d: %s: %s", id, path, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(reply)
}

func (p *processes) waitFor(what string, condition func() bool) {
	p.t.Helper()
	for deadline := time.Now().Add(60 * time.Second); !condition(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			p.t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// leader returns the running node that leads the latest term, or 0.
func (p *processes) leader() int {
	leader, term := 0, uint64(0)
	for id := range p.running {
		var st server.StatusReply
		if p.get(id, "/status", &st) == nil && st.Role == "leader" && st.Term > term {
			leader, term = id, st.Term
		}
	}
	return leader
}

func deposit(id string) ledger.Transaction {
	return ledger.Transaction{ID: id, Entries: []ledger.Entry{
		{Account: "bank", Side: ledger.Debit, Amount: 1},
		{Account: "alice", Side: ledger.Credit, Amount: 1},
	}}
}

func TestKillingTheLeaderLosesNothing(t *testing.T) {
	const (
		nodes        = 5
		clients      = 8
		kills        = 3
		acksPerRound = 60
	)
	p := startProcesses(t, nodes)
	var addrs []string
	for id := 1; id <= nodes; id++ {
		p.start(id)
		addrs = append(addrs, p.members[id])
	}
	c := client.New(addrs, clients)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	for _, a := range []ledger.Account{{ID: "bank", AllowOverdraft: true}, {ID: "alice"}} {
		if _, err := c.CreateAccount(ctx, a); err != nil {
			t.Fatal(err)
		}
	}

	var mu sync.Mutex
	var acked []string
	sent := 0
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(acked)
	}
	loadCtx, stopLoad := context.WithCancel(ctx)
	defer stopLoad()
	var wg sync.WaitGroup
	for i := range clients {
		wg.Go(func() {
			for n := 0; loadCtx.Err() == nil; n++ {
				id := fmt.Sprintf("c%d-%d", i, n)
				mu.Lock()
				sent++
				mu.Unlock()
				if _, err := c.Post(loadCtx, deposit(id)); err != nil {
					if !errors.Is(err, context.Canceled) {
						t.Errorf("post %s: %v", id, err)
					}
					return
				}
				mu.Lock()
				acked = append(acked, id)
				mu.Unlock()
			}
		})
	}

	for range kills {
		target := count() + acksPerRound
		p.waitFor("acknowledgements", func() bool { return count() >= target })
		leader := 0
		p.waitFor("a leader", func() bool { leader = p.leader(); return leader != 0 })
		p.kill(leader)
		target = count() + acksPerRound
		p.waitFor("writes to resume without the old leader", func() bool { return count() >= target })
		p.start(leader)
	}
	stopLoad()
	wg.Wait()

	// Sending every acknowledged deposit again must change nothing.
	for _, id := range acked {
		if replayed, err := c.Post(ctx, deposit(id)); err != nil || !replayed {
			t.Fatalf("acknowledged deposit %s is missing: %v, %v", id, replayed, err)
		}
	}
	balance, err := c.Balance(ctx, "alice")
	if err != nil {
		t.Fatal(err)
	}
	if balance < int64(len(acked)) || balance > int64(sent) {
		t.Fatalf("alice has %d; %d deposits were acknowledged and %d sent", balance, len(acked), sent)
	}

	// Every node, the restarted ones too, must end with the same ledger.
	p.waitFor("all nodes to agree", func() bool {
		digests := make(map[string]bool)
		for id := range p.members {
			var check server.CheckReply
			if err := p.get(id, "/check", &check); err != nil || !check.OK {
				t.Logf("node %d: %v %+v", id, err, check)
				return false
			}
			if check.Transactions != int(balance) {
				return false // still catching up
			}
			digests[check.Digest] = true
		}
		if len(digests) != 1 {
			t.Fatalf("same length but different ledgers: %v", digests)
		}
		return true
	})
	t.Logf("%d leader kills, %d deposits acknowledged, %d applied", kills, len(acked), balance)
}
