// Command ledgerd serves the ledger over HTTP.
//
// It has no shutdown procedure. Every acknowledged write is already on disk,
// so stopping it with a signal is as safe as a crash.
package main

import (
	"errors"
	"flag"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"raft-ledger/store"
	"raft-ledger/wal"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "address to listen on")
	dataDir := flag.String("data", "data", "directory for the log; created if missing, but its parent must exist")
	flag.Parse()

	if err := makeDir(*dataDir); err != nil {
		log.Fatal(err)
	}
	st, err := store.Open(wal.OS{}, filepath.Join(*dataDir, "ledger.wal"))
	if err != nil {
		log.Fatal(err)
	}
	accounts, transactions := st.Counts()
	log.Printf("recovered %d accounts and %d transactions", accounts, transactions)

	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("listening on %s", listener.Addr())
	srv := &http.Server{Handler: (&server{store: st}).handler(), ReadTimeout: 10 * time.Second}
	go func() { log.Fatal(srv.Serve(listener)) }()

	// The store only stops by itself when the log fails. What is on disk is
	// then unknown, so exit. A restart reads the disk again and finds out.
	<-st.Stopped()
	log.Fatalf("stopping: %v", st.Err())
}

// makeDir creates a directory and makes its name durable in the parent.
func makeDir(path string) error {
	if err := os.Mkdir(path, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return wal.OS{}.SyncDir(filepath.Dir(filepath.Clean(path)))
}
