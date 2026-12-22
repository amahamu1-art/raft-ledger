# raft-ledger

A double-entry ledger in Go that must never lose or invent money. The goal is a 5-node cluster using a hand-written Raft implementation. Today it is a single server that survives crashes, plus a tested leader election that the server does not use yet.

## Progress

- [x] 1. Single-server ledger
- [x] 2. Write-ahead log and crash recovery
- [x] 3a. Raft leader election
- [ ] 3b. Raft log replication and persistence
- [ ] 3c. Ledger on top of Raft
- [ ] 4. Fault injection and benchmarks
- [ ] 5. Live dashboard

## Run it

```bash
./demo.sh                              # deposit, payment, retry, overdraft, SIGKILL and recovery
go run ./cmd/ledgerd -data ./data      # serve on 127.0.0.1:8080
go test -race ./...
```

| Request | Purpose |
|---|---|
| `POST /accounts` | `{"id":"alice","allow_overdraft":false}` |
| `GET /accounts/{id}` | Account and balance |
| `POST /transactions` | `{"id":"p1","entries":[{"account":"alice","side":"debit","amount":300},{"account":"bob","side":"credit","amount":300}]}` |
| `GET /check` | Rebuild balances from the journal and compare |

A debit lowers a balance and a credit raises it. Amounts are whole numbers of the smallest unit. New writes return 201, and exact retries return 200 with `"replayed":true`. After a timeout or a 503, send the same request again with the same ID.

## How a write becomes durable

1. One goroutine takes every write that is waiting.
2. It validates them against the ledger plus the earlier writes in the group.
3. It appends the accepted ones to the log as **one** record and fsyncs once.
4. It applies them in memory. Readers only ever see durable data.
5. It replies.

| Package | Job |
|---|---|
| `ledger` | Accounting rules. In memory, deterministic, no I/O |
| `wal` | Append-only file of checksummed records |
| `store` | Joins the two and does group commit |
| `raft` | Leader election. Not connected to the server until 3c |
| `internal/simdisk` | Simulated disk for tests; forgets data that was not fsynced |

**Torn write or corruption?** Each record is fsynced before the next is written. So damage at the very end of the log is an unfinished write and is removed. Damage with a valid record after it means stored data has changed, and the server refuses to start. This is also why a group is one record: with several records per fsync, a power cut could save the second and lose the first, which would look like corruption.

**If fsync fails**, the server exits. It does not retry, because a second fsync can report success after the data was already dropped.

## Leader election

A node acts only when it gets a message (`Step`) or time passes (`Tick`). It runs on one goroutine and has no locks. Outgoing messages wait in an outbox until the end of the call. If the term or vote changed, it is fsynced first, so a node can never send a vote that it might forget in a crash.

The tests run whole clusters of 3 and 5 nodes on a simulated clock, network and disk. On every message they check that no term has two leaders and that no node votes for two candidates in one term. Each run is decided by its seed, so a failure can be replayed:

```bash
go test ./raft -run 'TestRandomFaults/nodes=5/seed=7$' -v
```

## Group commit

Durable writes through the `store` package, without HTTP. Ranges are the lowest and highest of 2 runs.

| Clients | One fsync per write | Group commit | p50 latency, before → after |
|---|---|---|---|
| 1 | 256–269 tx/s | 241–266 tx/s | 4.0 → 4.0 ms |
| 8 | 231–249 tx/s | 1,035–1,054 tx/s | 31–35 → 8.0 ms |
| 64 | 264–268 tx/s | 8,287–8,320 tx/s | 238–241 → 8.0 ms |

Apple M4, internal SSD, macOS 26.6.2, Go 1.27.5. On macOS, Go's `Sync` uses `F_FULLFSYNC`, which also flushes the drive's own cache. Reproduce with:

```bash
go test ./store -run '^$' -bench GroupCommit -benchtime 2s -count 2
```

## Known limits

- Damage to the very last record cannot be told apart from a torn write, so it is removed even if that write had been acknowledged. One disk cannot solve this; replication can.
- After a failed fsync and a restart, the operating system may still show data that never reached the disk.
- The log grows forever, and startup reads all of it into memory.
