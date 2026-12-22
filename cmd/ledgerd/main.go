// Command ledgerd runs one node of the ledger.
//
// It has no shutdown procedure. Every acknowledged write is already on disk, so
// stopping it with a signal is as safe as a crash.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"strconv"
	"strings"

	"raft-ledger/server"
)

func main() {
	id := flag.Int("id", 1, "this node's ID")
	peers := flag.String("peers", "1=127.0.0.1:8080", "all nodes, including this one, as id=host:port,...")
	dataDir := flag.String("data", "data", "directory for the log; created if missing, but its parent must exist")
	flag.Parse()

	members, err := parsePeers(*peers)
	if err != nil {
		log.Fatal(err)
	}
	if members[*id] == "" {
		log.Fatalf("-peers has no address for node %d", *id)
	}
	s, err := server.Start(server.Config{ID: *id, Members: members, DataDir: *dataDir})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("node %d listening on %s", *id, members[*id])

	// A node only stops by itself when its log fails. What is on disk is then
	// unknown, so exit. A restart reads the disk again and finds out.
	<-s.Failed()
	log.Fatalf("stopping: %v", s.Err())
}

func parsePeers(list string) (map[int]string, error) {
	members := make(map[int]string)
	for item := range strings.SplitSeq(list, ",") {
		idText, addr, _ := strings.Cut(item, "=")
		id, err := strconv.Atoi(idText)
		if err != nil || id < 1 {
			return nil, fmt.Errorf("-peers: %q must look like 1=host:port", item)
		}
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return nil, fmt.Errorf("-peers: node %d: %w", id, err)
		}
		if members[id] != "" {
			return nil, fmt.Errorf("-peers: node %d is listed twice", id)
		}
		members[id] = addr
	}
	return members, nil
}
