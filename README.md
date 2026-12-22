# raft-ledger

A double-entry ledger in Go that must never lose or invent money. The goal is a 5-node cluster using a hand-written Raft implementation. Today it is a single server that survives crashes, plus a tested Raft implementation that the server does not use yet.

## Progress

- [x] 1. Single-server ledger
- [x] 2. Write-ahead log and crash recovery
- [x] 3a. Raft leader election
- [x] 3b. Raft log replication and persistence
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
| `raft` | Leader election and log replication. Not connected to the server until 3c |
| `internal/simdisk` | Simulated disk for tests; forgets data that was not fsynced |

**Torn write or corruption?** Each record is fsynced before the next is written. So damage at the very end of the log is an unfinished write and is removed. Damage with a valid record after it means stored data has changed, and the server refuses to start. This is also why a group is one record: with several records per fsync, a power cut could save the second and lose the first, which would look like corruption.

**If fsync fails**, the server exits. It does not retry, because a second fsync can report success after the data was already dropped.

## Raft

The `raft` package follows Figure 2 of the [Raft paper](https://raft.github.io/raft.pdf). A node acts only when it gets a message (`Step`), a command (`Propose`), or time passes (`Tick`). It runs on one goroutine and has no locks. Every call ends in the same order:

1. Save the term, vote and log changes with one fsync.
2. If leader, work out what is committed.
3. Send the waiting messages. A node can therefore never send a promise that it might forget in a crash.
4. Apply what is committed.

**Old entries.** A leader only counts copies of entries from its own term, because an older entry can be on a majority of nodes and still be replaced (Figure 8 of the paper). A new leader adds an empty entry at once, and committing that commits everything before it.

**Removing entries.** Raft sometimes replaces the end of a node's log. The file is never cut for this. A new record says "from index N the log is now this", so a crash leaves either the old log or the new one.

The tests run whole clusters of 3 and 5 nodes on a simulated clock, network and disk, with crashes, partitions, and lost, duplicated and reordered messages. In every test they check that:

- no term has two leaders, and no node votes for two candidates in one term
- all nodes apply the same entries in the same order
- every new leader has every committed entry

Each run is decided by its seed, so a failure can be replayed:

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
- The logs grow forever, and startup reads all of them into memory.
- The Raft cluster has a fixed list of members.
