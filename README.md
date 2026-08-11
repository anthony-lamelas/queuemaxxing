# queuemaxxing

A frankenstein queue over HTTP: **FIFO or LIFO × priority × delay**, in any combination, on a storage engine it manages itself.

No database. No broker. No external queue. One process, one append-only log per queue.

```
delay + priority + LIFO     priority + FIFO     plain FIFO     LIFO
```
are not four implementations. They are one heap with a different comparator.

---

## The idea in one screen

Three observations do all the work:

1. **Ordering is a comparator.** FIFO, LIFO, priority-FIFO and priority-LIFO differ only in how two messages are compared. One binary heap plus one comparator function covers all of them, so adding a mode is ~3 lines, not a subsystem. → [`src/heap.ts`](src/heap.ts), [`Queue.isHigherPriority`](src/queue.ts)
2. **Delay is visibility, not ordering.** A second heap keyed on `availableAt` holds messages that exist but cannot be seen yet, and drains into the ready heap as they mature. Delay therefore composes with *every* ordering mode for free.
3. **Durability is a log.** Every state change is appended to a write-ahead log and fsync'd before the client is told it happened. Restarting replays the log. That single decision satisfies "durable", "survives restarts", and — because the log keeps history — makes replay possible.

---

## Quick start

```bash
npm install && npm run dev
```

Then open **http://localhost:4000** for the control panel: create queues of any mode, enqueue with priority and delay, and watch the ready / delayed / in-flight buckets update live.

```bash
docker compose up --build     # same thing, with a persistent volume
```

Prove the claims rather than trusting them:

```bash
npm test                  # 45 tests, each mapped to a requirement below
npm run prove-durability  # SIGKILLs the server mid-write, restarts, audits for loss
npm run bench             # measures the cost of durability
```

---

## The frankenstein matrix

A queue's behaviour is two flags, fixed at creation. Delay is per message, so it overlays any row.

| `mode` | `priority` | Delivery order | Use it for |
|---|---|---|---|
| `fifo` | `false` | oldest first | ordinary work queues |
| `lifo` | `false` | newest first | freshest-data-wins, stack semantics |
| `fifo` | `true` | priority, then oldest | prioritised work, fair within a tier |
| `lifo` | `true` | priority, then newest | incident handling: most urgent, most recent |

```bash
curl -X POST localhost:4000/queues -H 'content-type: application/json' \
  -d '{"name":"alerts","mode":"lifo","priority":true}'

curl -X POST localhost:4000/queues/alerts/messages -H 'content-type: application/json' \
  -d '{"payload":"disk 80% full","priority":9}'
curl -X POST localhost:4000/queues/alerts/messages -H 'content-type: application/json' \
  -d '{"payload":"PAGE","priority":0}'
curl -X POST localhost:4000/queues/alerts/messages -H 'content-type: application/json' \
  -d '{"payload":"retry in 30s","priority":0,"delayMs":30000}'

curl localhost:4000/queues/alerts/peek     # exact delivery order, without consuming
```

**Priority is a strict tiebreak over arrival order** — a priority queue where arrival order could win would not be a priority queue. **Lower number = higher priority** (as in `nice`), which is worth saying out loud because it is the opposite of what half of readers assume.

---

## How the requirements are met

### "Data must be persisted, durable and protected from application restarts"

Every mutation — `enqueue`, `lock`, `ack`, `nack`, `expire`, `dead` — is appended to `data/<queue>.wal` as one JSON line and **fsync'd before the HTTP response is sent**. A write the client saw succeed is on disk. A crash can therefore only lose writes that were never acknowledged, which no client is entitled to assume happened.

On boot the log is replayed to rebuild exact state, including a subtlety that matters: a message with a `lock` and no matching `ack` was in flight when the process died. It returns to the queue with its attempt counted, rather than being lost — at-least-once, not at-most-once.

A crash can tear the final line mid-write. That line is detected by parse failure and discarded, because it can only ever be an unacknowledged write. Corruption anywhere *earlier* in the log is a real fault and is raised rather than silently healed.

```
$ npm run prove-durability

killing the server mid-write (SIGKILL, no flush, no shutdown hook)
server killed after 2583 attempted / 2583 confirmed writes
restarting against the same data directory...
recovered: 2583 ready, 0 delayed, 0 in-flight

confirmed before kill  : 2583
recovered after restart: 2583
lost                   : 0
duplicated             : no

PASS — every acknowledged write survived an unclean kill
```

### "Storage cannot be delegated to a separate queue or database"

It isn't. Storage is [`src/wal.ts`](src/wal.ts): an append-only file, a group-committing writer, a recovery reader, and a retention-driven compactor. The only dependency in the entire project is Express, for HTTP routing. The data format is newline-delimited JSON, so the "database" can be inspected with `tail -f` and `jq`.

### "Queue must support concurrency"

This is the requirement Node makes interesting, so it is worth being precise rather than hand-waving *"Node is single-threaded, so there are no races."* That is half true. Node has no *data* races, but it has **interleaving races** at every `await`:

```ts
const msg = this.ready.peek();   // request A and request B both peek
await this.wal.append(...);      // <- the event loop switches to the other request
this.ready.pop();                // both pop: the same message is delivered twice
```

Two defences, in order of importance:

1. **Critical sections are synchronous.** State moves from `ready` to `leased` with no `await` in between, so no other request can observe the intermediate state. The bug above is impossible by construction, not by luck.
2. **A lock enforces that.** [`src/mutex.ts`](src/mutex.ts) makes the invariant explicit instead of leaving it to every future maintainer to notice. It is genuinely load-bearing for compaction, whose critical section really is async — it rewrites the log file underneath live operations.

`tests/concurrency.test.ts` builds the buggy implementation on purpose and asserts that it *does* double-deliver, so that the passing tests next to it mean something:

- 200 simultaneous consumers against 200 messages → every message delivered exactly once
- 300 producers racing 300 long-polling consumers → no loss, no duplication
- 100 concurrent acks and nacks interleaved → every lease resolved exactly once

---

## Performance, and what durability costs

```
$ npm run bench
node v23.5.0 on win32 x64, 13th Gen Intel Core i7-13700H

write-ahead log durability
  sequential writer, one fsync each           610 ops/sec   (820ms)
  concurrent writers, group commit        272,569 ops/sec   (18ms)

  group commit speedup under concurrency: 447x

queue operations
  enqueue (durable, priority)              86,196 ops/sec
  dequeue (durable lease)                 151,150 ops/sec
  ack                                     197,616 ops/sec
  replay log on boot                      286,547 ops/sec   (15,000 entries in 52ms)
```

fsync is a disk barrier costing on the order of a millisecond, which caps any naive design at roughly 600 durable writes/sec. **Group commit** batches every append arriving in the same event-loop tick into one write and one fsync, amortising the barrier across the batch. Same durability guarantee, ~450× the throughput. It is what Postgres and Kafka do, for the same reason.

This interacts with locking in a way that is easy to get wrong, and I got it wrong first: the initial implementation held the mutex *across* the fsync, so only one append was ever in flight, group commit had nothing to batch, and throughput collapsed to 517 ops/sec. The fix is to mutate in-memory state under the lock and take the durability barrier outside it. The benchmark is what caught it, which is most of the argument for having one.

---

## Beyond the brief

Things a queue is not much use without, so they are built rather than listed as future work:

- **Visibility timeouts** — a reserved message is leased, not deleted. If the consumer dies without acking, the lease lapses and the message is redelivered.
- **Dead-letter queue** — after `maxAttempts` failures a poison message is set aside instead of cycling forever and blocking the queue. `POST /queues/:name/dlq/redrive` puts them back.
- **Idempotency keys** — an optional `dedupKey` collapses a producer's retry into the original message within a configurable window (default 5 min).
- **Replay** — re-deliver already-processed messages from a log sequence number.
- **Long polling** — `waitMs` on dequeue blocks until a message arrives instead of returning empty and inviting a busy-loop.
- **Retention and compaction** — logs are trimmed to a retention window in the background, without breaking replay (see below).

---

## API

| Method | Path | Notes |
|---|---|---|
| `POST` | `/queues` | `{name, mode, priority, maxAttempts, retentionMs, dedupWindowMs, visibilityTimeoutMs}` |
| `GET` | `/queues` | stats for every queue |
| `GET` | `/queues/:name` | depth, in-flight, dead, log head sequence |
| `GET` | `/queues/:name/peek` | exact delivery order without consuming |
| `DELETE` | `/queues/:name` | drops the queue and its log |
| `POST` | `/queues/:name/messages` | `{payload, priority, delayMs, dedupKey}` → `201`, or `200` if deduplicated |
| `POST` | `/queues/:name/messages/next` | `{visibilityTimeoutMs, waitMs}` → `200` message, or `204` if empty |
| `POST` | `/queues/:name/messages/:id/ack` | completes the message |
| `POST` | `/queues/:name/messages/:id/nack` | returns it immediately, or dead-letters it |
| `GET` | `/queues/:name/dlq` | dead letters |
| `POST` | `/queues/:name/dlq/redrive` | dead letters → ready, attempts reset |
| `POST` | `/queues/:name/replay` | `{fromSeq, toSeq, limit}` re-injects history |
| `POST` | `/admin/compact` | trims logs to the retention window now |

---

## Repo layout

```
src/heap.ts     binary heap; the comparator is the ordering mode
src/mutex.ts    async lock; the concurrency argument lives in its doc comment
src/wal.ts      the storage engine: group commit, recovery, retention compaction
src/queue.ts    semantics: modes, delay, leases, attempts, dedup, replay
src/manager.ts  named queues + the registry that makes definitions durable
src/server.ts   HTTP surface
public/         the control panel (single file, no build step, no dependencies)
tests/          45 tests; every file maps to a claim in this README
scripts/        the benchmark and the kill-test
```

---

# Additional questions

## 1. How do you handle replay messages?

"Replay" means two different things, and a queue needs an answer to both.

### Accidental replay — the same message arrives twice

Unavoidable in any system that guarantees delivery. A consumer that crashes after processing but before acking *will* see the message again, because the alternative — acking first — loses messages instead, which is worse. This queue is explicitly **at-least-once**, and gives consumers what they need to cope:

- a stable `id` that survives redelivery, so a consumer can keep its own processed-set
- an `attempts` counter, so a consumer can tell a first delivery from a retry
- a dead-letter queue, so a message that can never succeed stops being retried
- a `replayOf` field, so a deliberate replay is distinguishable from a failure retry

On the producer side, `dedupKey` handles the other direction — a producer that retries a send it never saw succeed. Within the dedup window the second send returns the original message instead of creating a duplicate, so an HTTP retry can't double-charge a card.

I did not implement exactly-once, because across a network it does not exist. What is marketed as exactly-once is at-least-once plus deduplication at a transactional sink. This queue supplies the first half honestly and gives consumers the identifiers to implement the second.

### Deliberate replay — reprocess history on purpose

The one you want after shipping a bug: re-run last night's events through the fixed consumer.

```bash
curl -X POST localhost:4000/queues/events/replay -d '{"fromSeq": 1500}'
```

This works because of one deliberate storage decision. **Acking does not delete anything.** Messages leave the in-memory index when acked, but their log entries survive on disk until they age out of the retention window. Deletion is driven by *retention*, not by consumption — which is exactly why Kafka can rewind and a classic queue cannot.

Two properties worth calling out:

- **Replays are new messages**, with new ids and a `replayOf` pointing at the original. History is never rewritten, so the log stays append-only, a replay is auditable, and replaying twice is safe.
- **Replays are not themselves replay sources**, so rewinding repeatedly is linear rather than exponential.

This forced the one genuine design conflict in the project. Compaction wants to delete acked messages; replay needs them. The naive version of each breaks the other. The resolution is a retention window: an entry is kept if it is inside the window **or** belongs to a live message, and dropped only when it is genuinely unreachable. Sequence numbers are preserved across compaction, because clients hold them as cursors.

## 2. How would you refactor your queue into a Pub/Sub?

The storage engine is already a log, so most of the work is done. The refactor is a change of *cursor model*, not of storage.

> A queue is a log with one cursor that consumes. Pub/sub is a log with N cursors that don't.

Today, `ready` is the set of messages nobody has taken, and acking removes a message for everyone. For pub/sub:

**1. Replace the shared ready-set with per-subscription cursors.** A subscription becomes `{topic, name, position}` where `position` is a log sequence number. Delivery reads forward from `position`; acking advances it. The natural log op is `commit {subscriber, seq}`, persisted like everything else, so subscription progress is as durable as the messages.

**2. Fan-out becomes free.** N subscribers each hold their own cursor over one copy of the data. Publishing is a single append regardless of subscriber count — the property that makes pub/sub cheaper than N queues.

**3. Leases become per-subscription.** The in-flight map keys on `(subscriber, messageId)` rather than `messageId`, so a slow subscriber cannot hide a message from a fast one. Dead-lettering likewise becomes per-subscription.

**4. Compaction changes its input, and this is the part that bites.** Today compaction may drop anything outside the retention window. With subscribers it must also keep everything at or after the **slowest cursor**, or a lagging subscriber silently skips messages. So the rule becomes `min(retention cutoff, slowest committed cursor)` — and you now need the operational safety valve every log system has: a maximum lag after which a subscriber is force-advanced and told it lost data, so one dead subscriber cannot pin the log forever.

**5. Ordering modes narrow honestly.** FIFO falls out for free, since the log is totally ordered. LIFO and priority do *not* survive contact with a monotonic cursor — "read forward from position N" and "read highest priority first" are contradictory. In a real refactor I would keep topics FIFO-only and expose priority as a bounded re-order buffer at the subscriber, rather than pretend the two models compose.

What stays untouched: the WAL, group commit, recovery, retention, the HTTP shape. That is the payoff of having made the log the storage engine rather than an implementation detail of the queue.

## 3. If you had more time, what would you add?

Roughly in the order I would do them:

**Correctness and operations**
- **Exponential backoff on redelivery.** Today a nack returns a message immediately; a failing dependency turns into a hot loop. Backoff per attempt is a small change with a large blast-radius reduction.
- **Priority aging.** A steady stream of priority-0 work starves priority-9 forever. Raising effective priority with age bounds worst-case latency — the classic scheduler fix, and the most conspicuous gap in the current design.
- **`/metrics`** — depth, oldest-message age, redelivery rate, dead-letter rate. Oldest-message age is the number that actually predicts an outage.
- **Fault-injection tests** that tear writes at arbitrary offsets, not just at the tail, to prove recovery under nastier failures than a clean SIGKILL.

**Scale**
- **Segmented logs.** One file per queue means replay scans the whole file. Rotating at a size bound with a sparse offset index turns replay from O(log) into a seek, and makes retention a file deletion rather than a rewrite.
- **Partitions.** Shard a queue by key so ordering is preserved per key while throughput scales across cores — the tradeoff Kafka makes, and the only honest path past single-core limits.
- **Replication.** fsync protects against process death, not disk death. Raft over the log is the standard answer and the largest single item on this list.
- **Batch endpoints.** Enqueue and dequeue in batches; group commit already makes the write side nearly free.

**Interface**
- Streaming consumers over SSE or WebSocket instead of polling.
- Per-queue auth tokens and multi-tenancy.
- A typed client library, so consumers get ack/nack semantics rather than raw HTTP.

## 4. Why would users choose this over Amazon SQS, RabbitMQ or Apache Pulsar?

For most production workloads, they shouldn't, and I'd rather say so than pretend a weekend's work competes with a decade of operational hardening. There are, however, specific things those systems genuinely cannot do:

**Ordering combinations that don't exist elsewhere.** SQS has no LIFO and no priority — none, at any tier. RabbitMQ has priority but no LIFO. Getting "priority LIFO" or "priority FIFO with unbounded delay" from any of the three means building it in application code on top of a queue that's fighting you. Here it's two booleans.

**Unbounded delay.** SQS caps `DelaySeconds` at 15 minutes. Beyond that, the standard workaround is a scheduler plus a second queue. This stores an absolute timestamp, so a 30-day delay is the same code path as a 30-second one.

**No infrastructure.** One process and a directory. No broker cluster, no Erlang runtime and quorum queues, no ZooKeeper and BookKeeper. `docker compose up`, or `npm start`. For local development, CI, and integration tests, this is the difference between running the real queue and mocking one.

**Transparent, debuggable storage.** The database is newline-delimited JSON. When something is wrong you can `tail -f` it, `jq` it, and see the exact sequence of events. Debugging a message that vanished inside a managed broker is a support ticket.

### Where the incumbents win, plainly

| | queuemaxxing | SQS | RabbitMQ | Pulsar |
|---|---|---|---|---|
| Durability | fsync to one local disk | replicated across AZs | mirrored/quorum queues | replicated via BookKeeper |
| Survives disk failure | **no** | yes | yes | yes |
| High availability | **none — single process** | managed, transparent | clustered | clustered |
| Horizontal scale | **single node** | effectively unlimited | good | excellent |
| Operational maturity | **days** | a decade | ~15 years | ~9 years |
| Ecosystem, tooling, compliance | **minimal** | extensive | extensive | strong |
| Ordering modes | **FIFO/LIFO × priority × unbounded delay** | FIFO, ≤15 min delay | FIFO + priority | FIFO |
| Runs with zero infrastructure | **yes** | no | no | no |

**The honest summary:** if you're operating at scale on AWS, use SQS. Choose this when you need ordering semantics the incumbents can't express, when you want delay measured in days, or when you want a real queue — not a mock — running locally with no infrastructure and storage you can read with `cat`.

---

## Design decisions worth defending

- **Queue mode is fixed at creation.** Letting a consumer request LIFO from a FIFO queue would make the ordering guarantee meaningless.
- **Log sequence number is the arrival clock.** There is no separate counter: `seq` orders FIFO/LIFO, and is also the replay cursor. One monotonic, durable source of truth.
- **One log per queue,** so recovery, compaction and replay each operate on one self-contained file.
- **Replay creates new messages** rather than rewriting history, keeping the log append-only.
- **The durability barrier sits outside the lock,** so concurrent writers share an fsync instead of queueing behind one.
- **A torn tail is discarded; corruption mid-log is raised.** Silently healing real corruption would be worse than failing loudly.
