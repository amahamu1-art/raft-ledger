# raft-ledger

A double-entry ledger in Go, replicated across 5 nodes with a hand-written [Raft](https://raft.github.io/raft.pdf) implementation. It must never lose or invent money, even when nodes crash or the network splits.

![The leader is killed, then two nodes are cut off. Each time a new leader takes over and the total stays at 100,000.](docs/demo.gif)

## Results

- **2,000 fault-injection runs with no violation.** They contained 150,201 crashes, 171,581 partitions and 550,367 transfers. Every history was checked for linearizability.
- **1,106 transactions per second on 5 nodes** with 64 clients and fsync on. Latency was 57 ms at p50 and 99 ms at p99.
- **608 ms median pause when the leader is killed**, 914 ms at worst over 30 kills.

All nodes ran on one laptop, so there was no real network delay and they shared one disk. See [Benchmarks](#benchmarks).

## Run it

You need Go 1.27 or later.

```bash
go run ./cmd/cluster     # 5 nodes, a load generator and the dashboard on http://127.0.0.1:8080
./demo.sh                # the same idea with curl and 5 real processes
./run-cluster.sh         # 5 nodes on ports 9001 to 9005, to try things yourself
go test -race ./...
```

| Request | Purpose |
|---|---|
| `POST /accounts` | `{"id":"alice","allow_overdraft":false}` |
| `GET /accounts/{id}` | Account and up-to-date balance |
| `POST /transactions` | `{"id":"p1","entries":[{"account":"alice","side":"debit","amount":300},{"account":"bob","side":"credit","amount":300}]}` |
| `GET /status` | This node's role, term and progress |
| `GET /check` | Rebuild this node's balances from its journal and compare |

A debit lowers a balance and a credit raises it. Amounts are whole numbers of the smallest unit. New writes return 201 and exact retries return 200 with `"replayed":true`. Followers redirect to the leader, so use `curl -L`. After a timeout or a 503, send the same request again with the same ID.

## Browser demo

`web/` is a static website with the same dashboard. The page runs the same `raft`, `replica`, `ledger` and `wal` code, compiled to WebAssembly, on the simulated network and disk from the fault-injection tests. It needs no server. It shows how the cluster behaves, not how fast it is.

```bash
./build-web.sh serve     # build it and open http://127.0.0.1:8081
```

The built files are committed. Run `./build-web.sh` again after changing the Go code or the page.

## Website

The project's website, [raft-ledger.vercel.app](https://raft-ledger.vercel.app), is in `site/`. It copies the demo from `web/`, so Vercel builds it without Go. To run it locally you need Node 22.13 or later:

```bash
cd site && npm ci && npm run dev     # open http://localhost:5173
```

## Architecture

```mermaid
flowchart LR
  C[Client] -->|HTTP| L
  subgraph L[Leader]
    direction TB
    S1[server] --> R1[replica]
    R1 --> F1[raft]
    F1 --> W1[(wal)]
    F1 -->|committed commands| G1[ledger]
  end
  F1 <-->|AppendEntries, RequestVote| F2
  F1 <-->|to 4 followers| F3
  subgraph A[Follower]
    F2[raft] --> W2[(wal)]
    F2 --> G2[ledger]
  end
  subgraph B[Follower]
    F3[raft] --> W3[(wal)]
    F3 --> G3[ledger]
  end
```

| Package | Job |
|---|---|
| `ledger` | Accounting rules. In memory, deterministic, no I/O |
| `wal` | Append-only file of checksummed records |
| `raft` | Elections, log replication, linearizable reads. Knows nothing about ledgers |
| `replica` | Applies committed commands to the ledger and answers whoever is waiting |
| `server`, `client` | HTTP between clients and nodes, and between nodes |
| `internal/sim` | Whole clusters on a simulated clock, network and disk |
| `cmd/...` | `ledgerd` is one node, `cluster` the dashboard, `webdemo` its browser version, `bench` the benchmarks |

What happens to a payment:

1. The leader puts it in its log and fsyncs. Payments that are waiting together share one fsync.
2. The followers fsync it and confirm.
3. Once a majority has it on disk, it is committed.
4. Every node applies it, in the same order. Balances, overdrafts and duplicate IDs are checked here, so all nodes come to the same answer.
5. The client gets that answer.

## Design decisions

**Save first, then speak.** Outgoing messages wait until the term, vote and log changes are fsynced. This happens in one place, `flush` in [raft/node.go](raft/node.go), so a node can never send a promise that it might forget in a crash.

**Only entries of the current term are counted.** An older entry can be on a majority of nodes and still be replaced (Figure 8 of the paper). A new leader adds an empty entry at once, and committing that commits everything before it.

**Reads ask a majority.** A leader may have been replaced without knowing it. Before answering a read, it confirms with a round of heartbeats that it still leads (ReadIndex).

**The client picks the transaction ID.** After a timeout nobody knows whether a payment happened. Sending it again with the same ID is safe, because a transaction that was applied is never applied twice.

**The log file is never cut to remove Raft entries.** A new record says "from index N the log is now this", so a crash leaves either the old log or the new one.

**Torn write or corruption?** Each record is fsynced before the next is written. So damage at the very end is an unfinished write and is removed. Damage with a valid record after it means stored data has changed, and the node refuses to start.

**If fsync fails, the node stops.** A second fsync can report success after the data was already dropped.

**No locks in the core.** `raft` and `replica` act only when called, and one goroutine calls them. The simulator uses the same code with a fake clock, which is why one seed can replay a whole run.

## Fault injection

The simulator crashes nodes (also in the middle of a disk write), cuts links in one or both directions, and drops, delays, duplicates and reorders messages while clients make transfers. After each run it checks that:

- the total amount of money is unchanged and every node has an identical ledger
- no acknowledged transfer is missing, no refused one was applied, and none was applied twice
- the history is linearizable, using [porcupine](https://github.com/anishathalye/porcupine)

```bash
go test ./internal/sim                                          # short version
go test ./internal/sim -run TestFaults -long -seeds 2000        # the runs reported above
go test ./internal/sim -run TestFaults -seed 17 -v              # replay one seed
```

**The checks do catch bugs.** `TestBrokenRulesAreCaught` skips the fsync, forgets votes, or answers reads without ReadIndex. Each is detected.

**The worst bug it found** was a stale read. A node that refused a message from an old term repeated that message's read number in its reply. If the old leader had restarted and been elected again, it could take the reply for a fresh confirmation, and answer with an old balance. Seed 144 is kept as a regression test.

## Benchmarks

Apple M4, internal SSD (AP0256Z), macOS 26.6.2, Go 1.27.5, commit `fa85a94`. All nodes and clients ran in one process on one computer. That skips real network latency and makes all nodes share one disk. Raw results are in [bench/results](bench/results).

| Nodes | Clients | tx/s | p50 ms | p95 ms | p99 ms | CPU |
|---|---|---|---|---|---|---|
| 1 | 1 | 258 | 4.0 | 4.8 | 5.1 | 1% |
| 1 | 16 | 2,007 | 7.9 | 11.3 | 14.4 | 3% |
| 1 | 64 | 7,509 | 8.3 | 12.3 | 15.2 | 11% |
| 3 | 1 | 98 | 10.8 | 14.1 | 19.0 | 2% |
| 3 | 16 | 377 | 43.0 | 59.0 | 64.9 | 2% |
| 3 | 64 | 1,342 | 46.4 | 61.6 | 74.2 | 4% |
| 5 | 1 | 83 | 11.9 | 16.0 | 19.0 | 3% |
| 5 | 16 | 309 | 51.6 | 66.4 | 75.9 | 3% |
| 5 | 64 | 1,106 | 56.6 | 77.6 | 98.6 | 5% |

![Transactions per second with 64 clients: 7,509 on 1 node, 1,342 on 3 nodes and 1,106 on 5 nodes](docs/cost-of-copies.png)

**The disk is the limit.** The processor is almost idle, and one fsync takes about 4 ms. With one fsync per transaction instead of group commit, 5 nodes and 64 clients drop from 1,106 to 86 transactions per second. On macOS, Go's `Sync` also flushes the drive's own cache, which is slower than on many Linux systems.

![With 5 nodes and 64 clients, sharing disk syncs gives 1,106 transactions per second, against 86 with one sync per payment](docs/group-commit.png)

**Leader killed, 5 nodes, 30 trials:** writes were back after 608 ms (p50), 767 ms (p95) and 914 ms (longest). Most of this is the election timeout, chosen at random between 500 and 1,000 ms.

![Time until writes are back for each of 30 leader kills: median 608 ms, longest 914 ms](docs/leader-killed.png)

```bash
go run ./cmd/bench -duration 3s
go run ./cmd/bench -duration 3s -nodes 5 -clients 64 -batch 1
go run ./cmd/bench -failover 30
```

## Known limits

- The logs grow forever, and a restarting node replays all of its log. Snapshots would fix this.
- The list of nodes is fixed when the cluster starts.
- Nodes trust each other and their clients. There is no authentication or encryption, so do not expose the ports.
- A leader that is cut off keeps accepting requests until they time out after 3 seconds. It never confirms them.
- If a client's first attempt times out and a retry is refused for lack of money, the first attempt could in theory still arrive and succeed later.
- Damage to the very last log record looks like an unfinished write and is removed, even if that record had been confirmed.
- After a failed fsync and a restart, the operating system may still show data that never reached the disk.
