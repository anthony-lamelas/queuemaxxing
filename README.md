# queuemaxxing

A frankenstein queue over HTTP: **FIFO or LIFO × priority × delay**, in any combination, with its own storage engine.

No database, no broker, no external queue. One process, one append-only log per queue.

## Quick start

```bash
npm install && npm run dev
```

Open **http://localhost:4000** for the control panel. Or `docker compose up --build`.

```bash
npm test                  # 45 tests
npm run prove-durability  # SIGKILLs the server mid-write, restarts, audits for loss
npm run bench             # throughput
```

## How it works

**Ordering is a comparator.** FIFO, LIFO, priority-FIFO and priority-LIFO differ only in how two messages compare. So there's one binary heap and one comparator built from the queue's config — not four implementations:

```ts
// src/queue.ts
if (priorityEnabled && a.priority !== b.priority) return a.priority < b.priority;
return mode === "fifo" ? a.seq < b.seq : a.seq > b.seq;
```

**Delay is visibility, not ordering.** A second heap keyed on `availableAt` holds messages that exist but aren't visible yet, draining into the ready heap as they mature. Because it's a separate stage, delay composes with every ordering mode for free.

**Durability is a log.** Every state change (`enqueue`, `lock`, `ack`, `nack`, `expire`, `dead`) is appended to `data/<queue>.wal` as one JSON line and fsync'd before the client is told it happened. Boot replays the log to rebuild state.

Choose a queue's behaviour with two flags at creation; delay is per message and overlays any of them:

| `mode` | `priority` | Delivery order |
|---|---|---|
| `fifo` | `false` | oldest first |
| `lifo` | `false` | newest first |
| `fifo` | `true` | priority, then oldest |
| `lifo` | `true` | priority, then newest |

Priority is a strict tiebreak over arrival order, and **lower number = higher priority** (as in `nice`).

```bash
curl -X POST localhost:4000/queues -H 'content-type: application/json' \
  -d '{"name":"alerts","mode":"lifo","priority":true}'

curl -X POST localhost:4000/queues/alerts/messages -H 'content-type: application/json' \
  -d '{"payload":"PAGE","priority":0}'
curl -X POST localhost:4000/queues/alerts/messages -H 'content-type: application/json' \
  -d '{"payload":"retry later","priority":0,"delayMs":30000}'

curl localhost:4000/queues/alerts/peek   # delivery order, without consuming
```

## Meeting the requirements

### Data must be persisted, durable and protected from application restarts

Every mutation is appended to the write-ahead log and **fsync'd before the HTTP response is sent**, so anything a client saw succeed is on disk. A crash can only lose writes that were never acknowledged.

On boot the log is replayed to rebuild state. A message with a `lock` and no matching `ack` was in flight when the process died, so it returns to the queue with its attempt counted rather than being lost — at-least-once, not at-most-once. A crash can also tear the final line mid-write; that line fails to parse and is discarded, since it can only be an unacknowledged write. Corruption *earlier* in the log is a real fault and is raised rather than silently healed.

`npm run prove-durability` starts the server, loads it concurrently, `SIGKILL`s it with no flush or shutdown hook, restarts it and audits the result:

```
server killed after 8369 attempted / 8369 confirmed writes
recovered: 8369 ready, 0 delayed, 0 in-flight
lost: 0     duplicated: no

PASS — every acknowledged write survived an unclean kill
```

### Storage cannot be delegated to a separate queue or database

It isn't. Storage is [`src/wal.ts`](src/wal.ts) — an append-only file, a group-committing writer, a recovery reader and a retention-based compactor, written from scratch. The only dependency in the project is Express, for HTTP routing. The format is newline-delimited JSON, so the "database" can be read with `tail` and `jq`.

Writes are batched: every append arriving in the same event-loop tick shares one `fsync`. Since an fsync costs about a millisecond, that's the difference between ~600 and ~270,000 durable writes/sec. It's what Postgres and Kafka do, for the same reason.

### Queue must support concurrency

Node has no *data* races, but it has **interleaving races** at every `await`:

```ts
const msg = this.ready.peek();   // two requests both peek
await this.wal.append(...);      // the event loop switches between them
this.ready.pop();                // both pop — the same message goes out twice
```

Two defences. First, every critical section that touches queue state is **synchronous** — a message leaves `ready` and enters `leased` with no `await` in between, so the interleaving above is impossible by construction. Second, an async lock ([`src/mutex.ts`](src/mutex.ts)) enforces that invariant rather than leaving it to convention, and is genuinely required for compaction, which rewrites the log file underneath live operations.

`tests/concurrency.test.ts` builds the buggy version deliberately and asserts that it *does* double-deliver, so the tests beside it mean something:

- 200 simultaneous consumers, 200 messages → each delivered exactly once
- 300 producers racing 300 long-polling consumers → no loss, no duplication
- 100 concurrent acks and nacks → every lease resolved exactly once

## Also included

Visibility timeouts (a reserved message is leased, not deleted), a dead-letter queue with redrive after `maxAttempts` failures, idempotency keys, replay, long polling, and background retention compaction.

## API

| Method | Path | |
|---|---|---|
| `POST` | `/queues` | `{name, mode, priority, maxAttempts, retentionMs, dedupWindowMs, visibilityTimeoutMs}` |
| `GET` | `/queues` · `/queues/:name` | stats |
| `GET` | `/queues/:name/peek` | delivery order without consuming |
| `DELETE` | `/queues/:name` | drop queue and log |
| `POST` | `/queues/:name/messages` | `{payload, priority, delayMs, dedupKey}` |
| `POST` | `/queues/:name/messages/next` | `{visibilityTimeoutMs, waitMs}` → `200`, or `204` if empty |
| `POST` | `/queues/:name/messages/:id/ack` · `/nack` | settle a message |
| `GET` | `/queues/:name/dlq` · `POST /dlq/redrive` | dead letters |
| `POST` | `/queues/:name/replay` | `{fromSeq, toSeq, limit}` |

---

# Additional questions

## 1. How do you handle replay messages?

"Replay" means two different things, and both need an answer.

**Accidental replay — the same message arrives twice.** Unavoidable in any system that guarantees delivery: a consumer that crashes after working but before acking will see the message again, because the alternative (ack first) loses messages instead. This queue is explicitly **at-least-once** and gives consumers what they need to cope — a stable `id` that survives redelivery, an `attempts` counter to distinguish a retry from a first delivery, a dead-letter queue so a message that can never succeed stops being retried, and a `replayOf` field so a deliberate replay is distinguishable from a failure.

On the producer side, an optional `dedupKey` handles the other direction: a producer retrying a send it never saw succeed. Within the dedup window the retry returns the original message instead of creating a duplicate, so an HTTP retry can't double-charge a card.

I didn't implement exactly-once, because across a network it doesn't exist. What's marketed as exactly-once is at-least-once plus deduplication at a transactional sink. This supplies the first half honestly and gives consumers the identifiers to do the second.

**Deliberate replay — reprocess history on purpose,** the one you want after shipping a bug:

```bash
curl -X POST localhost:4000/queues/events/replay -d '{"fromSeq": 1500}'
```

This works because of one storage decision: **acking doesn't delete anything.** Messages leave the in-memory index when acked, but their log entries stay on disk until they age out of a retention window. Deletion is driven by retention, not consumption — exactly why Kafka can rewind and a classic queue can't.

Replays are injected as *new* messages with new ids and a `replayOf` pointer, so history is never rewritten, a replay is auditable, and replaying twice is safe. Replays aren't themselves replay sources, so rewinding repeatedly stays linear rather than exponential.

This forced the one real design conflict in the project: compaction wants to delete acked messages, replay needs them. The resolution is that an entry is kept if it's inside the retention window **or** belongs to a live message, and dropped only when genuinely unreachable. Sequence numbers survive compaction, because clients hold them as cursors.

## 2. How would you refactor your queue into a Pub/Sub?

The storage engine is already a log, so this is a change of *cursor model*, not of storage.

> A queue is a log with one cursor that consumes. Pub/sub is a log with N cursors that don't.

**Replace the shared ready-set with per-subscription cursors.** A subscription becomes `{topic, name, position}` where `position` is a log sequence number. Delivery reads forward from it; acking advances it, persisted as a `commit {subscriber, seq}` entry so subscription progress is as durable as the messages.

**Fan-out becomes free.** N subscribers each hold a cursor over one copy of the data, so publishing is a single append regardless of subscriber count — the property that makes pub/sub cheaper than N queues.

**Leases become per-subscription,** keyed on `(subscriber, messageId)`, so a slow subscriber can't hide a message from a fast one.

**Compaction changes, and this is the part that bites.** It must now also keep everything at or after the *slowest* cursor, or a lagging subscriber silently skips messages. The rule becomes `min(retention cutoff, slowest committed cursor)` — plus the safety valve every log system needs: a maximum lag after which a subscriber is force-advanced and told it lost data, so one dead subscriber can't pin the log forever.

**Ordering modes narrow honestly.** FIFO falls out free, since the log is totally ordered. LIFO and priority don't survive contact with a monotonic cursor — "read forward from N" and "read highest priority first" are contradictory. I'd keep topics FIFO-only and expose priority as a bounded re-order buffer at the subscriber rather than pretend the models compose.

The WAL, group commit, recovery, retention and HTTP shape are untouched. That's the payoff of making the log the storage engine rather than an implementation detail of the queue.

## 3. If you had more time, what would you add?

**Correctness and operations**
- **Exponential backoff on redelivery.** A nack currently returns a message immediately, so a failing dependency becomes a hot loop.
- **Priority aging.** A steady stream of priority-0 work starves priority-9 forever. Raising effective priority with age bounds worst-case latency — the classic scheduler fix, and the most conspicuous gap here.
- **`/metrics`** — depth, redelivery rate, and oldest-message age, which is the number that actually predicts an outage.
- **Fault injection** tearing writes at arbitrary offsets, not just the tail.

**Scale**
- **Segmented logs.** One file per queue means replay scans the whole file. Rotating at a size bound with a sparse offset index makes replay a seek and retention a file deletion.
- **Partitions**, so ordering is preserved per key while throughput scales across cores.
- **Replication.** fsync protects against process death, not disk death. Raft over the log is the standard answer and the largest item here.
- **Batch endpoints** — group commit already makes the write side nearly free.

**Interface** — streaming consumers over SSE/WebSocket, per-queue auth, and a typed client library so consumers get ack/nack semantics instead of raw HTTP.

## 4. Why would users choose this over Amazon SQS, RabbitMQ or Apache Pulsar?

For most production workloads they shouldn't, and I'd rather say so than pretend a few days' work competes with a decade of operational hardening. There are specific things those systems genuinely can't do:

**Ordering combinations that don't exist elsewhere.** SQS has no LIFO and no priority at all. RabbitMQ has priority but no LIFO. Getting "priority LIFO" from any of the three means building it in application code on top of a queue that's fighting you. Here it's two booleans.

**Unbounded delay.** SQS caps `DelaySeconds` at 15 minutes; past that the workaround is a scheduler plus a second queue. This stores an absolute timestamp, so a 30-day delay is the same code path as a 30-second one.

**No infrastructure.** One process and a directory — no broker cluster, no Erlang runtime, no ZooKeeper and BookKeeper. For local development, CI and integration tests, that's the difference between running the real queue and mocking one.

**Transparent storage.** The database is newline-delimited JSON. When something is wrong you can `tail -f` it and see the exact sequence of events, rather than filing a support ticket about a message that vanished inside a managed broker.

### Where the incumbents win, plainly

| | queuemaxxing | SQS | RabbitMQ | Pulsar |
|---|---|---|---|---|
| Durability | fsync to one local disk | replicated across AZs | mirrored/quorum queues | replicated via BookKeeper |
| Survives disk failure | **no** | yes | yes | yes |
| High availability | **none — single process** | managed | clustered | clustered |
| Horizontal scale | **single node** | effectively unlimited | good | excellent |
| Operational maturity | **days** | a decade | ~15 years | ~9 years |
| Ordering modes | **FIFO/LIFO × priority × unbounded delay** | FIFO, ≤15 min delay | FIFO + priority | FIFO |
| Zero infrastructure | **yes** | no | no | no |

**The honest summary:** if you're operating at scale on AWS, use SQS. Choose this when you need ordering semantics the incumbents can't express, delay measured in days, or a real queue — not a mock — running locally with storage you can read with `cat`.
