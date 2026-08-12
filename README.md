# queuemaxxing

A frankenstein queue over HTTP: **FIFO or LIFO × priority × delay**, in any combination, with its own storage engine. No database, no broker — one process and one append-only log per queue.

## Run it

```bash
npm install && npm run dev     # or: docker compose up --build
```

Open **http://localhost:4000** for the control panel (there's a user guide in the top right).

```bash
npm test                  # 45 tests
npm run prove-durability  # SIGKILLs the server mid-write, restarts, audits for loss
npm run bench             # throughput
```

## How it works

**Ordering is a comparator.** FIFO, LIFO, priority-FIFO and priority-LIFO differ only in how two messages compare, so there's one binary heap and one comparator built from the queue's config — not four implementations:

```ts
if (priorityEnabled && a.priority !== b.priority) return a.priority < b.priority;
return mode === "fifo" ? a.seq < b.seq : a.seq > b.seq;
```

**Delay is visibility, not ordering.** A second heap keyed on `availableAt` holds messages that exist but aren't visible yet, draining into the ready heap as they mature. Being a separate stage, it composes with every ordering mode for free.

**Durability is a log.** Every state change is appended to `data/<queue>.wal` and fsync'd before the client is told it happened. Boot replays the log to rebuild state.

Two flags at creation pick the behaviour; delay is per message and overlays any of them. Priority is a strict tiebreak over arrival order, and **lower number = higher priority**.

| `mode` | `priority` | Delivery order |
|---|---|---|
| `fifo` | `false` | oldest first |
| `lifo` | `false` | newest first |
| `fifo` | `true` | priority, then oldest |
| `lifo` | `true` | priority, then newest |

Also included: visibility timeouts, a dead-letter queue with redrive, idempotency keys, replay, long polling, and retention compaction.

## Meeting the requirements

**Persisted, durable, survives restarts.** Every mutation is fsync'd before the HTTP response is sent, so anything a client saw succeed is on disk; a crash can only lose writes that were never acknowledged. On boot the log is replayed — and a message holding a lock with no matching ack was in flight when the process died, so it returns to the queue with its attempt counted rather than being lost. A torn final line is discarded (it can only be an unacknowledged write); corruption earlier in the log is raised rather than silently healed.

`npm run prove-durability` hard-kills the server under load and audits the restart: **8,369 confirmed writes, 0 lost.**

**No delegated storage.** Storage is [`src/wal.ts`](src/wal.ts) — an append-only file, a group-committing writer, a recovery reader and a retention-based compactor, written from scratch. The only dependency in the project is Express, for routing. Appends arriving in the same event-loop tick share one fsync, which is the difference between ~600 and ~270,000 durable writes/sec.

**Concurrency.** Node has no *data* races, but it has interleaving races at every `await` — peek, `await` the log write, then pop, and two requests pop the same message. Every critical section that touches queue state is therefore **synchronous**, so the interleaving is impossible by construction, and an async lock ([`src/mutex.ts`](src/mutex.ts)) enforces that rather than leaving it to convention. `tests/concurrency.test.ts` builds the buggy version deliberately and asserts it *does* double-deliver, then proves this one doesn't: 200 simultaneous consumers, each message delivered exactly once.

---

# Additional questions

## 1. How do you handle replay messages?

Two different things, both needing an answer.

**Accidental replay** — the same message arriving twice. Unavoidable in any system that guarantees delivery: a consumer that crashes after working but before acking will see the message again, because the alternative loses messages instead. This queue is explicitly **at-least-once** and gives consumers the tools to cope — a stable `id`, an `attempts` counter, a dead-letter queue, and a `replayOf` field so a deliberate replay is distinguishable from a failure. On the producer side, an optional `dedupKey` collapses a retry of a send that was never confirmed, so an HTTP retry can't double-charge a card. I didn't implement exactly-once because across a network it doesn't exist — what's sold as exactly-once is at-least-once plus dedup at a transactional sink.

**Deliberate replay** — reprocessing history on purpose after shipping a bug. `POST /queues/:name/replay {fromSeq}` re-delivers from a log position. This works because **acking doesn't delete anything**: messages leave the in-memory index but their log entries stay on disk until they age out of a retention window. Deletion is driven by retention, not consumption — exactly why Kafka can rewind and a classic queue can't.

That forced the one real design conflict here: compaction wants to delete acked messages, replay needs them. The resolution is that an entry is kept if it's inside the retention window **or** belongs to a live message. Replays are injected as *new* messages with a `replayOf` pointer, so history is never rewritten and replaying twice is safe.

## 2. How would you refactor your queue into a Pub/Sub?

The storage engine is already a log, so it's a change of cursor model, not of storage.

> A queue is a log with one cursor that consumes. Pub/sub is a log with N cursors that don't.

Replace the shared ready-set with **per-subscription cursors** — `{topic, name, position}`, where delivery reads forward and acking advances the position, persisted as its own log entry. Fan-out then costs nothing: N subscribers hold cursors over one copy of the data, so publishing is a single append regardless of subscriber count. Leases become per-subscription so a slow subscriber can't hide a message from a fast one.

The part that bites is compaction. It must now keep everything at or after the **slowest cursor**, or a lagging subscriber silently skips messages — so the rule becomes `min(retention cutoff, slowest committed cursor)`, plus a maximum-lag safety valve that force-advances a dead subscriber rather than letting it pin the log forever.

Ordering modes also narrow honestly: FIFO falls out free since the log is totally ordered, but LIFO and priority contradict a monotonic cursor. I'd keep topics FIFO-only and offer priority as a bounded re-order buffer at the subscriber rather than pretend the models compose.

## 3. If you had more time, what would you add?

- **Exponential backoff on redelivery** — a nack currently returns a message immediately, so a failing dependency becomes a hot loop.
- **Priority aging** — a steady stream of priority-0 work starves priority-9 forever. The most conspicuous gap.
- **Segmented logs** — replay currently scans the whole file; rotating at a size bound with an offset index makes it a seek and retention a file deletion.
- **Replication** — fsync protects against process death, not disk death. Raft over the log is the standard answer and the largest item here.
- **Partitions**, so ordering holds per key while throughput scales past one core.
- **`/metrics`**, particularly oldest-message age, which is the number that predicts an outage.
- Batch endpoints, streaming consumers, and per-queue auth.

## 4. Why would users choose this over Amazon SQS, RabbitMQ or Apache Pulsar?

For most production workloads they shouldn't, and I'd rather say that than pretend a few days' work competes with a decade of hardening. There are specific things the incumbents can't do:

- **Ordering combinations that don't exist elsewhere.** SQS has no LIFO and no priority at all; RabbitMQ has priority but no LIFO. Getting "priority LIFO" from any of them means building it in application code. Here it's two booleans.
- **Unbounded delay.** SQS caps `DelaySeconds` at 15 minutes; past that you need a scheduler and a second queue. This stores an absolute timestamp, so 30 days is the same code path as 30 seconds.
- **No infrastructure.** One process and a directory — no broker cluster, no Erlang, no ZooKeeper. For local dev and CI that's the difference between running the real queue and mocking one.
- **Transparent storage.** The database is newline-delimited JSON you can `tail` and `jq`, rather than a support ticket about a message that vanished inside a managed broker.

### Where they win, plainly

| | queuemaxxing | SQS | RabbitMQ | Pulsar |
|---|---|---|---|---|
| Survives disk failure | **no** | yes | yes | yes |
| High availability | **none — single process** | managed | clustered | clustered |
| Horizontal scale | **single node** | effectively unlimited | good | excellent |
| Operational maturity | **days** | a decade | ~15 years | ~9 years |
| Ordering modes | **FIFO/LIFO × priority × unbounded delay** | FIFO, ≤15 min delay | FIFO + priority | FIFO |
| Zero infrastructure | **yes** | no | no | no |

**Honest summary:** if you're at scale on AWS, use SQS. Choose this when you need ordering semantics the incumbents can't express, delay measured in days, or a real queue running locally with storage you can read with `cat`.
