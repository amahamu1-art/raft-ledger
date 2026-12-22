// Command ledgerd serves the ledger over HTTP.
package main

import (
	"flag"
	"log"
	"net"
	"net/http"
	"time"

	"raft-ledger/ledger"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "address to listen on")
	flag.Parse()

	s := &server{ledger: ledger.New()}
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("listening on %s", listener.Addr())
	srv := &http.Server{Handler: s.handler(), ReadTimeout: 10 * time.Second}
	log.Fatal(srv.Serve(listener))
}
