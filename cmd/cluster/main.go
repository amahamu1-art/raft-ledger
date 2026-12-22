// Command cluster starts 5 nodes, a load generator and a dashboard, all in one
// process on this computer.
//
//	go run ./cmd/cluster
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"raft-ledger/client"
	"raft-ledger/internal/localcluster"
	"raft-ledger/ledger"
)

const (
	nodeCount    = 5
	customers    = 20
	startBalance = 5_000
	loadClients  = 8
	loadPause    = 40 * time.Millisecond // so that the demo does not fill the disk
)

func main() {
	port := flag.Int("port", 8080, "port of the dashboard, which listens on localhost only")
	dataDir := flag.String("data", "", "directory for the nodes' data; by default a temporary one that is deleted at the end")
	flag.Parse()
	if err := run(*port, *dataDir); err != nil {
		log.Fatal(err)
	}
}

func run(port int, dataDir string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if dataDir == "" {
		dir, err := os.MkdirTemp("", "raft-ledger-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		dataDir = dir
	}
	listener, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		return err
	}
	defer listener.Close()
	cluster, err := localcluster.Start(nodeCount, dataDir, 0)
	if err != nil {
		return err
	}
	defer cluster.Stop()

	d := newDashboard(cluster)
	go watch(ctx, d)
	go func() {
		if err := generateLoad(ctx, cluster, d.CountTransfer); err != nil && ctx.Err() == nil {
			log.Printf("load generator: %v", err)
		}
	}()
	log.Printf("dashboard: http://%s", listener.Addr())
	failed := make(chan error, 1)
	go func() { failed <- http.Serve(listener, handler(d)) }()
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
		return nil
	}
}

func accountName(i int) string { return fmt.Sprintf("customer-%d", i) }

func transfer(id, from, to string, amount int64) ledger.Transaction {
	return ledger.Transaction{ID: id, Entries: []ledger.Entry{
		{Account: from, Side: ledger.Debit, Amount: amount},
		{Account: to, Side: ledger.Credit, Amount: amount},
	}}
}

// generateLoad gives every customer the same balance and then moves money
// between them until ctx ends. It calls count for every successful transfer.
func generateLoad(ctx context.Context, cluster *localcluster.Cluster, count func()) error {
	c := client.New(cluster.Addrs(), loadClients)
	if _, err := c.CreateAccount(ctx, ledger.Account{ID: "bank", AllowOverdraft: true}); err != nil {
		return err
	}
	for i := range customers {
		if _, err := c.CreateAccount(ctx, ledger.Account{ID: accountName(i)}); err != nil {
			return err
		}
		if _, err := c.Post(ctx, transfer("deposit-"+accountName(i), "bank", accountName(i), startBalance)); err != nil {
			return err
		}
	}
	run := time.Now().UnixNano() // keeps IDs unique when -data is used again
	for worker := range loadClients {
		go func() {
			for n := 0; ctx.Err() == nil; n++ {
				from := rand.IntN(customers)
				to := (from + 1 + rand.IntN(customers-1)) % customers
				id := fmt.Sprintf("%d-%d-%d", run, worker, n)
				// The only expected error is an account that is short of money.
				if _, err := c.Post(ctx, transfer(id, accountName(from), accountName(to), int64(1+rand.IntN(100)))); err == nil {
					count()
				}
				time.Sleep(loadPause)
			}
		}()
	}
	return nil
}
