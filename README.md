# minidb

A small database storage engine in Go, written from scratch to learn how a
database really works: how it keeps data on disk, how an index makes a lookup
fast, and how it gets back on its feet after a crash.

Only the Go standard library. No SQLite, no B-tree package, no parser
generator.

This is a learning project. Don't put real data in it.

## Run it

```bash
go build ./cmd/minidb
./minidb -db ./mydb
```

```
minidb> CREATE TABLE users (id INT, name TEXT, age INT);
minidb> INSERT INTO users VALUES (1,'alice',30), (2,'bob',25), (3,'carol',41);
minidb> CREATE INDEX users_age ON users (age);
minidb> SELECT name, age FROM users WHERE age > 28 ORDER BY age DESC;
name  | age
------+----
carol | 41
alice | 30
```

`BEGIN`, `COMMIT`, `ROLLBACK` and `EXPLAIN` work too. Type `.help` in the shell
for the rest.

Tests:

```bash
go test ./...
go test -race ./...
```

## How it fits together

```
SQL text
  -> query     parse it, pick the index or a full scan
  -> txn       locks, so two transactions don't step on each other
  -> table     rows live in a chain of heap pages
     index     a B+tree for fast lookups
  -> buffer    keeps hot pages in memory
  -> storage   4 KiB pages in one file

  wal          every change is written to the log first, so after a crash
               finished work can be redone and unfinished work undone
```

## DSA used in this project

Nothing here is new. These are textbook ideas, and this table shows where each
one actually does a job in the code.

| What | Where | What it does here | Cost |
|---|---|---|---|
| B+tree | [index/btree.go](index/btree.go) | the index: search, insert with [split](index/btree.go#L559), delete with [borrow](index/btree.go#L905) and [merge](index/btree.go#L854) | O(log n) page reads |
| Linked leaves | [index/btree.go:1014](index/btree.go#L1014) | range scans walk sideways along the leaves instead of going back up to the root | O(log n + k) |
| Binary search | [index/btree.go:177](index/btree.go#L177) | finding a key inside one node | O(log m), m = keys in the node |
| Doubly linked list, kept in two int slices | [buffer/replacer.go:41](buffer/replacer.go#L41) | LRU: a page moves to the front every time it is used | O(1), no allocation |
| Circular array with a reference bit | [buffer/replacer.go:181](buffer/replacer.go#L181) | Clock: every page gets a second chance before it is thrown out | at most 2 sweeps |
| Last k access times per frame | [buffer/replacer.go:272](buffer/replacer.go#L272) | LRU-2: one big scan can't push out the pages that are used all the time | O(frames) per eviction |
| Hash map | [buffer/pool.go:80](buffer/pool.go#L80) | page id to frame, the pool's page table | O(1) average |
| Stack | [buffer/pool.go:250](buffer/pool.go#L250) | free frames get used before anything is evicted | O(1) |
| Slotted page | [storage/slotted.go:136](storage/slotted.go#L136) | records of any size, and a record keeps its id even when its bytes move | O(slots) to find a free slot |
| Sorted array with shifting | [storage/slotted.go:246](storage/slotted.go#L246) | B+tree nodes keep their slots in key order | O(slots) |
| Compaction | [storage/slotted.go:352](storage/slotted.go#L352) | squeeze out the holes deletes leave behind | O(page size) |
| Linked list stored on disk | [storage/disk.go:249](storage/disk.go#L249) | free pages are chained through the pages themselves | O(1) |
| Bounded candidate list | [table/heap.go:46](table/heap.go#L46) | up to 64 pages with free room, tried before growing the file | O(64) worst case |
| CRC32C checksum | [storage/page.go:150](storage/page.go#L150) | catches bit rot and half written pages | O(page size) |
| Append-only log | [wal/manager.go:164](wal/manager.go#L164) | an LSN is a byte offset, so finding a record is one seek | O(1) to find |
| Backward linked list (PrevLSN) | [db/recovery.go:304](db/recovery.go#L304) | undo walks one transaction's changes backwards | O(records it wrote) |
| Graph + DFS cycle check | [txn/lock.go:364](txn/lock.go#L364) | finds deadlocks in the wait-for graph and kills the youngest | O(V + E) |
| Compatibility matrix + join of two modes | [txn/lock.go:92](txn/lock.go#L92) | intention locks: rows take S or X, their table takes IS or IX first, so CREATE INDEX and DROP TABLE (X on the table) wait for every transaction working inside it | O(1) per check |
| Order-preserving encoding | [db/catalog.go:195](db/catalog.go#L195) | ints stored big endian with the sign bit flipped, so a plain byte compare sorts them right, negatives too | O(1) |
| Lexer + recursive descent parser | [query/parser.go:238](query/parser.go#L238) | turns SQL text into a statement | O(tokens) |
| Random tests against a model | [storage/storage_test.go:263](storage/storage_test.go#L263), [index/btree_test.go:485](index/btree_test.go#L485) | 20,000 random page ops checked against a Go map, 6,000 tree inserts and deletes checked against a model | |

## Benchmarks

```
┌─ minidb benchmarks ────────────────────────────────────────────┐
│ 50,000 row table, AMD Ryzen 7 7445HS, NVMe, Windows            │
│                                                                │
│ point lookup, B+tree                    8.6 µs                 │
│ point lookup, no index                 10.2 ms  ~1,180x slower │
│ range scan 1,000 rows, B+tree          1.15 ms                 │
│ range scan 1,000 rows, no index        21.4 ms  ~19x slower    │
│ full scan, 50,000 rows                 23.9 ms  ~2.1M rows/s   │
│                                                                │
│ insert, no index                        2.8 µs                 │
│ insert, with index                      6.6 µs                 │
│ update / delete                   4.3 / 3.4 µs                 │
│                                                                │
│ buffer pool 16 pages (61% hits)        25.6 µs  2.3 disk reads │
│ buffer pool 4096 pages (100%)           4.9 µs  ~5x faster     │
│                                                                │
│ commit, waits for fsync                 3.0 ms                 │
│ commit, no fsync                       12.8 µs  not crash safe │
│ recovery, 20,773 log records          12-20 ms                 │
└────────────────────────────────────────────────────────────────┘
```

Run them yourself:

```bash
go test -run '^$' -bench . -benchtime 300x ./bench/
```

These are from one laptop, run on 2026-11-26, with fsync off everywhere except
the commit rows. They move around between runs: over four runs the B+tree
lookup went from 6.8 to 8.6 µs and the big pool lookup from 3.1 to 4.9 µs. The
fsync commit stayed at 2.7 to 3.0 ms every time, which is a lot slower than the
0.48 ms in [DETAILS.md](DETAILS.md) from an earlier run. The code didn't change,
the disk just took longer to fsync this time. That is pretty much the point of
that row: waiting for the disk costs far more than everything else here.

## Honest limits

What it can't do, said plainly:

- **It's a learning project.** It has never run a real workload. The crash
  tests fake a power cut by throwing away memory. They never pull a real plug.
- **No MVCC.** Readers block writers and writers block readers.
- **One lock per B+tree.** Two inserts into the same table's index go one at
  a time.
- **A crash in the middle of a B+tree split** can leave that index needing a
  rebuild. The table data itself is always fine.
- **Schema changes don't take part in transactions.** CREATE TABLE, CREATE
  INDEX and DROP TABLE each commit on their own, so inside `BEGIN` they are
  refused. They do wait for every transaction working in the table, and
  everyone else waits for them.
- **No phantom protection.** Run the same range query twice in one
  transaction and you can see rows someone else just added.
- **Freed pages are never reused.** Pages emptied by a merge or a dropped
  table just sit there, so the file only grows.
- **One process per database.** Two programs opening the same files at once
  is not supported.
- **The SQL is tiny.** One table per query, WHERE only joins conditions with
  AND, and the only types are INT and TEXT. No JOIN, no GROUP BY, no COUNT or
  SUM, no subqueries.
- **ORDER BY sorts every matching row in memory**, and LIMIT is applied after
  that sort. `ORDER BY ... LIMIT 10` on a big table still sorts the whole
  table, and the whole result has to fit in RAM.
- **Some steps are plain linear scans.** LRU-K looks at every frame to evict
  one, and finding a free slot in a page walks the slot array.
- **The benchmarks come from one laptop**, with fsync off everywhere except
  the commit rows. The no-index numbers already run from a fully warm cache, so
  on a cold disk the gap to the indexed numbers would be even bigger.

## More

- [DETAILS.md](DETAILS.md): every part, all the tests and the full benchmark
  table
- [DESIGN.md](DESIGN.md): why things are built this way, and what happens if
  the process dies at each step
