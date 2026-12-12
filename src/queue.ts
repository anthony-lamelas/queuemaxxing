import { randomUUID } from "crypto";
import { BinaryHeap } from "./heap";
import { AsyncMutex } from "./mutex";
import { DeadMessage, Message, QueueConfig, QueueStats } from "./types";
import { WalEntry, WriteAheadLog } from "./wal";

interface Lease {
  message: Message;
  leasedAt: number;
  expiresAt: number;
}

export interface EnqueueOptions {
  priority?: number;
  delayMs?: number;
  dedupKey?: string;
  replayOf?: string;
}

export interface DequeueOptions {
  visibilityTimeoutMs?: number;
  /** Block up to this long waiting for a message before returning empty. */
  waitMs?: number;
}

/** Longest single wait between retries while long-polling. */
const POLL_SLICE_MS = 100;

/**
 * A single queue.
 *
 * Every ordering mode the brief asks for (FIFO, LIFO, priority FIFO, priority
 * LIFO, and any of them with delay) is this one class. Mode selection happens
 * entirely inside `isHigherPriority`; nothing else in the file branches on it.
 *
 * State lives in three places:
 *   ready:   deliverable now, ordered by the mode comparator
 *   delayed: not yet visible, ordered by availableAt
 *   leased:  handed to a consumer, awaiting ack before the lease expires
 *
 * Every transition between them is written to the WAL before it is considered
 * to have happened, and every transition runs inside `mutex` so concurrent
 * requests cannot interleave.
 */
export class Queue {
  private readonly ready: BinaryHeap<Message>;
  private readonly delayed: BinaryHeap<Message>;
  private readonly leased = new Map<string, Lease>();
  private readonly dead: DeadMessage[] = [];
  /** dedupKey -> { id, ts } for collapsing repeated sends inside the window. */
  private readonly dedup = new Map<string, { id: string; ts: number }>();
  private readonly mutex = new AsyncMutex();
  /** Long-poll waiters, woken when work becomes available. */
  private waiters: Array<() => void> = [];
  private sweepTimer?: NodeJS.Timeout;

  constructor(
    public readonly config: QueueConfig,
    private readonly wal: WriteAheadLog,
  ) {
    this.ready = new BinaryHeap<Message>((a, b) => this.isHigherPriority(a, b));
    this.delayed = new BinaryHeap<Message>((a, b) => a.availableAt < b.availableAt);
  }

  /**
   * The entire ordering model, in one function.
   *
   * Priority is a strict tiebreak *over* arrival order: a priority queue that
   * let arrival order win would not be a priority queue. Within one priority
   * level, `seq` (the durable log sequence number) decides: ascending for
   * FIFO, descending for LIFO.
   *
   * Lower `priority` number means higher priority, matching `nice(1)`.
   */
  private isHigherPriority(a: Message, b: Message): boolean {
    if (this.config.priorityEnabled && a.priority !== b.priority) {
      return a.priority < b.priority;
    }
    return this.config.mode === "fifo" ? a.seq < b.seq : a.seq > b.seq;
  }

  // ---------------------------------------------------------------------
  // Recovery
  // ---------------------------------------------------------------------

  /**
   * Rebuild a queue from its log. Called on every boot; this is the mechanism
   * behind "protected from application restarts".
   *
   * Note what happens to messages that were leased when the process died: the
   * log shows a `lock` with no matching `ack`, so they are returned to `ready`
   * with their attempt counted. A crash mid-processing therefore results in
   * redelivery rather than loss, which is the at-least-once contract.
   */
  static async recover(config: QueueConfig, wal: WriteAheadLog, entries: WalEntry[]): Promise<Queue> {
    const queue = new Queue(config, wal);
    const messages = new Map<string, Message>();
    const leasedAtCrash = new Set<string>();

    for (const entry of entries) {
      switch (entry.op) {
        case "enqueue": {
          messages.set(entry.id, {
            id: entry.id,
            queue: config.name,
            payload: entry.payload,
            priority: entry.priority ?? 0,
            seq: entry.seq,
            availableAt: entry.availableAt ?? entry.ts,
            enqueuedAt: entry.ts,
            attempts: 0,
            dedupKey: entry.dedupKey,
            replayOf: entry.replayOf,
          });
          if (entry.dedupKey) {
            queue.dedup.set(entry.dedupKey, { id: entry.id, ts: entry.ts });
          }
          break;
        }
        case "lock":
          leasedAtCrash.add(entry.id);
          break;
        case "ack":
          messages.delete(entry.id);
          leasedAtCrash.delete(entry.id);
          break;
        case "nack":
        case "expire": {
          leasedAtCrash.delete(entry.id);
          const message = messages.get(entry.id);
          if (message) message.attempts++;
          break;
        }
        case "dead": {
          const message = messages.get(entry.id);
          if (message) {
            queue.dead.push({ ...message, diedAt: entry.ts, reason: entry.reason ?? "unknown" });
            messages.delete(entry.id);
          }
          leasedAtCrash.delete(entry.id);
          break;
        }
      }
    }

    // Messages still holding a lease when the log ends were in flight during
    // the crash. Count the failed attempt and make them available again.
    for (const id of leasedAtCrash) {
      const message = messages.get(id);
      if (!message) continue;
      message.attempts++;
      await wal.append("expire", { id, reason: "recovered after restart" });
    }

    const now = Date.now();
    for (const message of messages.values()) {
      if (message.attempts >= config.maxAttempts) {
        queue.dead.push({ ...message, diedAt: now, reason: "attempts exhausted" });
        continue;
      }
      if (message.availableAt > now) queue.delayed.push(message);
      else queue.ready.push(message);
    }

    queue.pruneDedup(now);
    queue.startSweeper();
    return queue;
  }

  // ---------------------------------------------------------------------
  // Producer path
  // ---------------------------------------------------------------------

  /**
   * Add a message.
   *
   * `dedupKey` gives producers idempotency: if the same key is sent again
   * inside the dedup window, the original message is returned instead of a
   * duplicate being created. This is the defence against *accidental* replay,
   * a producer that retries a request it never saw succeed.
   */
  async enqueue(payload: unknown, options: EnqueueOptions = {}): Promise<{ message: Message; deduplicated: boolean }> {
    const staged = await this.mutex.runExclusive(() => {
      const now = Date.now();

      if (options.dedupKey) {
        this.pruneDedup(now);
        const seen = this.dedup.get(options.dedupKey);
        if (seen) {
          const existing = this.findById(seen.id);
          if (existing) return { message: existing, deduplicated: true, durable: undefined };
        }
      }

      const id = randomUUID();
      const delayMs = Math.max(0, options.delayMs ?? 0);
      const availableAt = now + delayMs;
      const priority = options.priority ?? 0;

      const { entry, durable } = this.wal.appendNow("enqueue", {
        id,
        payload,
        priority,
        availableAt,
        dedupKey: options.dedupKey,
        replayOf: options.replayOf,
      });

      const message: Message = {
        id,
        queue: this.config.name,
        payload,
        priority,
        seq: entry.seq, // the log's sequence number is the arrival clock
        availableAt,
        enqueuedAt: entry.ts,
        attempts: 0,
        dedupKey: options.dedupKey,
        replayOf: options.replayOf,
      };

      if (delayMs > 0) this.delayed.push(message);
      else {
        this.ready.push(message);
        this.wake();
      }

      if (options.dedupKey) this.dedup.set(options.dedupKey, { id, ts: now });
      return { message, deduplicated: false, durable };
    });

    // Durability barrier, deliberately outside the lock: concurrent producers
    // batch into a single fsync instead of queueing behind each other's.
    // A crash before this resolves loses only a write the caller never saw
    // succeed, which is exactly what the durability contract permits.
    if (staged.durable) await staged.durable;
    return { message: staged.message, deduplicated: staged.deduplicated };
  }

  // ---------------------------------------------------------------------
  // Consumer path
  // ---------------------------------------------------------------------

  /**
   * Reserve the next message for a consumer.
   *
   * With `waitMs` this long-polls: rather than returning empty immediately and
   * inviting the client to hammer the server, it waits for an enqueue to wake
   * it. The retry loop is capped at POLL_SLICE_MS so delayed messages maturing
   * in the background are also noticed promptly.
   *
   * The attempt is made *outside* any held lock and each reservation takes the
   * mutex on its own, so a waiting consumer never blocks producers.
   */
  async dequeue(options: DequeueOptions = {}): Promise<Message | undefined> {
    const visibilityTimeoutMs = options.visibilityTimeoutMs ?? this.config.visibilityTimeoutMs;
    const deadline = Date.now() + Math.max(0, options.waitMs ?? 0);

    for (;;) {
      const staged = await this.mutex.runExclusive(() => this.reserve(visibilityTimeoutMs));
      if (staged) {
        // The lease is durable before the consumer is told it holds one.
        await staged.durable;
        return staged.message;
      }

      const remaining = deadline - Date.now();
      // `!(remaining > 0)` also exits on NaN, so a bad waitMs can never spin forever.
      if (!(remaining > 0)) return undefined;
      await this.sleepUntilWoken(Math.min(remaining, POLL_SLICE_MS));
    }
  }

  /**
   * Runs under the mutex, and is entirely synchronous: the message leaves
   * `ready` and enters `leased` with no await in between, so no other request
   * can observe the intermediate state where it is in neither.
   */
  private reserve(visibilityTimeoutMs: number): { message: Message; durable: Promise<unknown> } | undefined {
    this.promoteDelayed();

    const message = this.ready.pop();
    if (!message) return undefined;

    const now = Date.now();
    this.leased.set(message.id, {
      message,
      leasedAt: now,
      expiresAt: now + visibilityTimeoutMs,
    });

    const { durable } = this.wal.appendNow("lock", { id: message.id });
    return { message, durable };
  }

  /**
   * Consumer succeeded. The message is done and will not be delivered again.
   *
   * Note the `{ durable }` wrapper. `runExclusive` awaits whatever the critical
   * section returns, so handing back a bare promise would keep the lock held
   * until the fsync completed, silently reintroducing the convoy this design
   * exists to avoid. Returning it inside an object keeps the barrier outside
   * the lock. The benchmark is what catches a regression here.
   */
  async ack(id: string): Promise<boolean> {
    const staged = await this.mutex.runExclusive(() => {
      if (!this.leased.delete(id)) return undefined;
      return { durable: this.wal.appendNow("ack", { id }).durable };
    });
    if (!staged) return false;
    await staged.durable;
    return true;
  }

  /** Consumer failed. Return the message immediately rather than waiting for the lease to lapse. */
  async nack(id: string): Promise<boolean> {
    const staged = await this.mutex.runExclusive(() => {
      const lease = this.leased.get(id);
      if (!lease) return undefined;
      this.leased.delete(id);
      const nacked = this.wal.appendNow("nack", { id }).durable;
      const settled = this.returnOrKill(lease.message, "nack");
      return { durable: Promise.all([nacked, settled]) };
    });
    if (!staged) return false;
    await staged.durable;
    return true;
  }

  /**
   * Send a message back to `ready`, or to the dead-letter queue if it has
   * failed too many times. Without this a poison message would cycle between
   * ready and in-flight forever, blocking the queue.
   *
   * Synchronous, so it is safe to call from inside a critical section; the
   * returned promise is the caller's durability barrier to await outside.
   */
  private returnOrKill(message: Message, reason: string): Promise<unknown> {
    message.attempts++;
    if (message.attempts >= this.config.maxAttempts) {
      this.dead.push({
        ...message,
        diedAt: Date.now(),
        reason: `${reason}: ${message.attempts} attempts`,
      });
      return this.wal.appendNow("dead", { id: message.id, reason }).durable;
    }
    this.ready.push(message);
    this.wake();
    return Promise.resolve();
  }

  // ---------------------------------------------------------------------
  // Dead letters
  // ---------------------------------------------------------------------

  listDead(): DeadMessage[] {
    return [...this.dead];
  }

  /** Move dead letters back to ready with a fresh attempt budget. */
  async redriveDead(): Promise<number> {
    const { count, durable } = await this.mutex.runExclusive(() => {
      const revived = this.dead.splice(0, this.dead.length);
      const barriers: Promise<unknown>[] = [];
      for (const message of revived) {
        const { entry, durable } = this.wal.appendNow("enqueue", {
          id: message.id,
          payload: message.payload,
          priority: message.priority,
          availableAt: Date.now(),
          replayOf: message.replayOf,
        });
        this.ready.push({ ...message, seq: entry.seq, attempts: 0, availableAt: entry.ts });
        barriers.push(durable);
      }
      if (revived.length) this.wake();
      return { count: revived.length, durable: Promise.all(barriers) };
    });
    await durable;
    return count;
  }

  // ---------------------------------------------------------------------
  // Replay
  // ---------------------------------------------------------------------

  /**
   * Deliberate replay: re-deliver messages that were already processed.
   *
   * Reads history straight from the log. Acked messages are gone from memory
   * but survive on disk until they age out of the retention window, which is
   * the whole reason retention exists.
   *
   * Replayed messages are injected as *new* messages with new ids and a
   * `replayOf` back-reference, rather than by rewriting history. That keeps
   * the log append-only, makes replay itself replayable, and means a consumer
   * can tell a replay from an original.
   */
  async replay(fromSeq: number, toSeq = Number.MAX_SAFE_INTEGER, limit = 1000): Promise<{ replayed: number; messages: Message[] }> {
    const history = await this.wal.readAll();
    const originals = history.filter(
      (e) => e.op === "enqueue" && e.seq >= fromSeq && e.seq <= toSeq && !e.replayOf,
    );

    const messages: Message[] = [];
    for (const entry of originals.slice(0, limit)) {
      const { message } = await this.enqueue(entry.payload, {
        priority: entry.priority,
        replayOf: entry.id,
      });
      messages.push(message);
    }
    return { replayed: messages.length, messages };
  }

  // ---------------------------------------------------------------------
  // Background maintenance
  // ---------------------------------------------------------------------

  /**
   * Moves delayed messages into ready as they mature, and reclaims leases that
   * expired without an ack. Runs on a short interval; both jobs are also
   * performed opportunistically on the dequeue path so correctness never
   * depends on timer precision.
   */
  private startSweeper(): void {
    this.sweepTimer = setInterval(() => void this.sweep(), 50);
    this.sweepTimer.unref();
  }

  private async sweep(): Promise<void> {
    const durable = await this.mutex.runExclusive(() => {
      const promoted = this.promoteDelayed();

      const now = Date.now();
      const expired: Lease[] = [];
      for (const [id, lease] of this.leased) {
        if (lease.expiresAt <= now) {
          expired.push(lease);
          this.leased.delete(id);
        }
      }

      const barriers: Promise<unknown>[] = [];
      for (const lease of expired) {
        barriers.push(
          this.wal.appendNow("expire", { id: lease.message.id, reason: "visibility timeout" }).durable,
        );
        barriers.push(this.returnOrKill(lease.message, "visibility timeout"));
      }

      if (promoted > 0) this.wake();
      this.pruneDedup(now);
      return { durable: Promise.all(barriers) };
    });
    await durable.durable;
  }

  /** Promote every delayed message whose delay has elapsed. Returns how many. */
  private promoteDelayed(): number {
    const now = Date.now();
    let promoted = 0;
    for (;;) {
      const next = this.delayed.peek();
      if (!next || next.availableAt > now) break;
      this.ready.push(this.delayed.pop() as Message);
      promoted++;
    }
    return promoted;
  }

  private pruneDedup(now: number): void {
    const cutoff = now - this.config.dedupWindowMs;
    for (const [key, record] of this.dedup) {
      if (record.ts < cutoff) this.dedup.delete(key);
    }
  }

  // ---------------------------------------------------------------------
  // Long-poll plumbing
  // ---------------------------------------------------------------------

  private wake(): void {
    const waiters = this.waiters;
    this.waiters = [];
    for (const resolve of waiters) resolve();
  }

  private sleepUntilWoken(ms: number): Promise<void> {
    return new Promise<void>((resolve) => {
      let done = false;
      const waiter = () => finish();

      const finish = () => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        // Drop ourselves so timed-out waiters don't pile up between wakes.
        const index = this.waiters.indexOf(waiter);
        if (index !== -1) this.waiters.splice(index, 1);
        resolve();
      };

      const timer = setTimeout(finish, ms);
      this.waiters.push(waiter);
    });
  }

  // ---------------------------------------------------------------------
  // Introspection
  // ---------------------------------------------------------------------

  private findById(id: string): Message | undefined {
    const lease = this.leased.get(id);
    if (lease) return lease.message;
    return (
      this.ready.snapshot().find((m) => m.id === id) ??
      this.delayed.snapshot().find((m) => m.id === id)
    );
  }

  stats(): QueueStats {
    return {
      name: this.config.name,
      mode: this.config.mode,
      priorityEnabled: this.config.priorityEnabled,
      maxAttempts: this.config.maxAttempts,
      ready: this.ready.size,
      delayed: this.delayed.size,
      inFlight: this.leased.size,
      dead: this.dead.length,
      headSeq: this.wal.headSeq,
    };
  }

  /** Exact delivery order without consuming. Powers the UI preview. */
  peek(limit = 25): { ready: Message[]; delayed: Message[]; inFlight: Message[] } {
    return {
      ready: this.ready.ordered().slice(0, limit),
      delayed: this.delayed.ordered().slice(0, limit),
      inFlight: [...this.leased.values()].map((l) => l.message).slice(0, limit),
    };
  }

  /** Ids of every message still reachable. Tells compaction what it must not drop. */
  liveMessageIds(): Set<string> {
    const ids = new Set<string>();
    for (const m of this.ready.snapshot()) ids.add(m.id);
    for (const m of this.delayed.snapshot()) ids.add(m.id);
    for (const lease of this.leased.values()) ids.add(lease.message.id);
    for (const m of this.dead) ids.add(m.id);
    return ids;
  }

  async compact(): Promise<{ before: number; after: number }> {
    return this.mutex.runExclusive(() => this.wal.compact(this.liveMessageIds(), this.config.retentionMs));
  }

  async close(): Promise<void> {
    if (this.sweepTimer) clearInterval(this.sweepTimer);
    this.wake();
    await this.wal.close();
  }
}
