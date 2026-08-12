# queuemaxxing

A frankenstein queue over HTTP: **FIFO or LIFO × priority × delay**, in any combination, with its own storage engine. No database, no broker. One process, one append-only log per queue.

## Run it

```bash
npm install && npm run dev     # or: docker compose up --build
```

Open **http://localhost:4000** for the control panel. There's a user guide linked in the top right.

```bash
npm test                  # 45 tests
npm run prove-durability  # SIGKILLs the server mid-write, restarts, audits for loss
npm run bench             # throughput
```

## How it works

**Ordering is a comparator.** FIFO, LIFO, priority-FIFO and priority-LIFO only differ in how two messages compare. So there's one binary heap and one comparator built from the queue's config, not four implementations:

```ts
if (priorityEnabled && a.priority !== b.priority) return a.priority < b.priority;
return mode === "fifo" ? a.seq < b.seq : a.seq > b.seq;
```

**Delay is visibility, not ordering.** A second heap keyed on `availableAt` holds messages that exist but aren't visible yet, and drains into the ready heap as they mature. Because it's a separate stage, delay works with every ordering mode for free.

**Durability is a log.** Every state change is appended to `data/<queue>.wal` and fsync'd before the client is told it happened. Boot replays the log to rebuild state.

Two flags at creation pick the behaviour. Delay is set per message and works on top of any of them. Priority is a strict tiebreak over arrival order, and **lower number = higher priority**.

| `mode` | `priority` | Delivery order |
|---|---|---|
| `fifo` | `false` | oldest first |
| `lifo` | `false` | newest first |
| `fifo` | `true` | priority, then oldest |
| `lifo` | `true` | priority, then newest |

Also included: visibility timeouts, a dead-letter queue with redrive, idempotency keys, replay, long polling, and retention compaction.

## Meeting the requirements

**Persisted, durable, survives restarts.** Every mutation is fsync'd before the HTTP response goes out, so anything a client saw succeed is on disk. A crash can only lose writes that were never acknowledged. On boot the log is replayed. If a message holds a lock with no matching ack, it was in flight when the process died, so it goes back on the queue with its attempt counted instead of being lost. A torn final line gets discarded, since it can only be an unacknowledged write. Corruption earlier in the log is a real fault, so that throws instead of being silently patched over.

`npm run prove-durability` hard-kills the server under load and audits the restart: **8,369 confirmed writes, 0 lost.**

**No delegated storage.** Storage is [`src/wal.ts`](src/wal.ts): an append-only file, a group-committing writer, a recovery reader and a retention-based compactor, all written from scratch. The only dependency in the project is Express, for routing. Appends that arrive in the same event-loop tick share one fsync, which is the difference between ~600 and ~270,000 durable writes/sec.

**Concurrency.** Node has no *data* races, but it does have interleaving races at every `await`. Peek at the head, await the log write, then pop, and two requests pop the same message. So every critical section that touches queue state is **synchronous**, which makes that interleaving impossible, and an async lock ([`src/mutex.ts`](src/mutex.ts)) enforces it rather than leaving it to convention. `tests/concurrency.test.ts` builds the buggy version on purpose and asserts that it *does* double-deliver, then proves this one doesn't: 200 simultaneous consumers, every message delivered exactly once.

---

# Additional questions

## 1. How do you handle replay messages?

Two separate problems.

**Accidental.** Any queue that guarantees delivery will hand you the same message twice, since a consumer can crash after doing the work but before acking. This queue is at-least-once, so consumers get a stable `id`, an `attempts` counter, and a `replayOf` field to tell a retry from a replay. Producers get an optional `dedupKey`, so retrying a send that was never confirmed won't charge a card twice. I skipped exactly-once because it doesn't exist over a network. What gets sold as exactly-once is at-least-once plus dedup at the sink.

**Deliberate.** Reprocessing history after you ship a bug. `POST /replay {fromSeq}` re-sends from a log position. It works because acking doesn't delete anything: messages leave memory, but their log entries stay on disk until they age out of a retention window. Deletion runs on retention, not consumption, which is why Kafka can rewind and a normal queue can't. Replays go in as new messages pointing back at the original, so history stays append-only.

## 2. How would you refactor your queue into a Pub/Sub?

Storage is already a log, so this changes the cursor model, not the storage.

> A queue is a log with one cursor that consumes. Pub/sub is a log with N cursors that don't.

Swap the shared ready-set for per-subscription cursors, `{topic, name, position}`. Delivery reads forward, acking advances the position, and that gets logged like everything else. Fan-out is then free, since N subscribers read one copy of the data and publishing stays a single append.

The hard part is compaction. It has to keep everything at or after the slowest cursor, or a lagging subscriber silently skips messages. So the rule becomes `min(retention cutoff, slowest cursor)`, plus a max-lag valve so one dead subscriber can't pin the log forever.

Ordering also narrows. FIFO is free because the log is already ordered, but LIFO and priority contradict a forward-only cursor, so I'd keep topics FIFO-only rather than pretend they compose.

## 3. If you had more time, what would you add?

- **Exponential backoff on redelivery.** A nack returns the message immediately today, so a failing dependency turns into a hot loop.
- **Priority aging.** Steady priority-0 traffic starves priority-9 forever. Biggest gap.
- **Segmented logs.** Replay scans the whole file. Rotating with an offset index makes it a seek, and retention a file delete.
- **Replication.** fsync survives process death, not disk death. Raft over the log is the standard fix.
- **Partitions**, so ordering holds per key while throughput scales past one core.
- **`/metrics`**, especially oldest-message age, which is the number that predicts an outage.

## 4. Why would users choose this over Amazon SQS, RabbitMQ or Apache Pulsar?

Mostly they shouldn't. A few days of work doesn't beat a decade of hardening. But four things here the incumbents can't do:

- **Ordering they can't express.** SQS has no LIFO and no priority at all. RabbitMQ has priority but no LIFO. Getting priority LIFO out of either means writing it yourself. Here it's two booleans.
- **Unbounded delay.** SQS caps delay at 15 minutes, after which you need a scheduler and a second queue. This stores an absolute timestamp, so 30 days costs the same as 30 seconds.
- **No infrastructure.** One process and a directory. No cluster, no Erlang, no ZooKeeper. For local dev and CI that's the difference between running the real queue and mocking one.
- **Storage you can read.** The database is newline-delimited JSON you can `tail` and `jq`.

### Where they win

| | queuemaxxing | SQS | RabbitMQ | Pulsar |
|---|---|---|---|---|
| Survives disk failure | **no** | yes | yes | yes |
| High availability | **none, single process** | managed | clustered | clustered |
| Horizontal scale | **single node** | effectively unlimited | good | excellent |
| Operational maturity | **days** | a decade | ~15 years | ~9 years |
| Ordering modes | **FIFO/LIFO × priority × unbounded delay** | FIFO, ≤15 min delay | FIFO + priority | FIFO |
| Zero infrastructure | **yes** | no | no | no |

If you're at scale on AWS, use SQS. Use this when you need ordering the incumbents can't express, delay measured in days, or a real queue running locally with storage you can read with `cat`.
