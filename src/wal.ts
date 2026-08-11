import * as fs from "fs";
import * as fsp from "fs/promises";
import * as path from "path";

/**
 * Operations recorded in the log. Together they are a complete history of the
 * queue: replaying them in order reconstructs exact state, which is what makes
 * restarts safe without any external database.
 */
export type WalOp =
  | "enqueue" // a message entered the queue
  | "lock" // a consumer reserved it (lease started)
  | "ack" // consumer confirmed success; message is done
  | "nack" // consumer reported failure; message returns to ready
  | "expire" // lease elapsed with no ack; message returns to ready
  | "dead"; // attempts exhausted; message moved to the dead-letter queue

export interface WalEntry {
  seq: number;
  ts: number;
  op: WalOp;
  id: string;
  payload?: unknown;
  priority?: number;
  availableAt?: number;
  dedupKey?: string;
  replayOf?: string;
  reason?: string;
}

export interface WalOptions {
  /**
   * When true (default) writes are batched and flushed with a single fsync per
   * batch. When false every append gets its own fsync — slower, and used by
   * the benchmark to quantify what group commit actually buys.
   */
  groupCommit?: boolean;
  /** When false, skip fsync entirely. Benchmark-only; never for real use. */
  fsync?: boolean;
}

interface PendingWrite {
  line: string;
  entry: WalEntry;
  resolve: (entry: WalEntry) => void;
  reject: (err: Error) => void;
}

/**
 * Append-only write-ahead log. This IS the storage engine — there is no
 * database underneath it, per the brief.
 *
 * Durability contract: `append()` does not resolve until the bytes have been
 * written *and* fsync'd. Because the HTTP layer awaits that promise before
 * responding, any enqueue the client saw succeed has survived to disk. A
 * crash can therefore lose only writes that were never acknowledged.
 *
 * Throughput comes from group commit: concurrent appends that arrive in the
 * same event-loop tick are concatenated into one write and share a single
 * fsync. fsync is a millisecond-scale disk barrier, so amortising it across a
 * batch is the difference between hundreds and tens of thousands of ops/sec.
 * This is the same trick Postgres and Kafka use, for the same reason.
 */
export class WriteAheadLog {
  private seq = 0;
  private fd: number;
  private pending: PendingWrite[] = [];
  private flushScheduled = false;
  /** Serialises flushes so two batches can never interleave bytes on disk. */
  private flushChain: Promise<void> = Promise.resolve();
  private readonly groupCommit: boolean;
  private readonly useFsync: boolean;
  private closed = false;

  private constructor(
    private readonly filePath: string,
    fd: number,
    startSeq: number,
    options: WalOptions,
  ) {
    this.fd = fd;
    this.seq = startSeq;
    this.groupCommit = options.groupCommit !== false;
    this.useFsync = options.fsync !== false;
  }

  /** Highest sequence number written. The replay high-water mark. */
  get headSeq(): number {
    return this.seq;
  }

  /**
   * Open (or create) a log and read back its full history.
   *
   * A crash can leave a torn final line, since a partial write is possible
   * even though each completed append is fsync'd. We detect that by parse
   * failure and drop the trailing fragment: it can only ever be a write that
   * was never acknowledged to a client, so discarding it is safe and is the
   * standard recovery behaviour for a line-oriented log.
   */
  static async open(
    filePath: string,
    options: WalOptions = {},
  ): Promise<{ wal: WriteAheadLog; entries: WalEntry[]; torn: boolean }> {
    await fsp.mkdir(path.dirname(filePath), { recursive: true });

    const entries: WalEntry[] = [];
    let maxSeq = 0;
    let torn = false;

    if (fs.existsSync(filePath)) {
      const raw = await fsp.readFile(filePath, "utf8");
      const lines = raw.split("\n");
      for (let i = 0; i < lines.length; i++) {
        const line = lines[i].trim();
        if (!line) continue;
        try {
          const entry = JSON.parse(line) as WalEntry;
          entries.push(entry);
          if (entry.seq > maxSeq) maxSeq = entry.seq;
        } catch {
          // Only the final line may legitimately be torn. Anything earlier
          // means real corruption, so surface it rather than silently healing.
          if (i < lines.length - 2) {
            throw new Error(`${filePath}: corrupt entry at line ${i + 1}`);
          }
          torn = true;
        }
      }
    }

    const fd = fs.openSync(filePath, "a");
    return { wal: new WriteAheadLog(filePath, fd, maxSeq, options), entries, torn };
  }

  /**
   * Stage an entry and hand back both halves of the write separately:
   *
   *   entry   — available immediately, with its sequence number already
   *             assigned, so callers can update in-memory state at once
   *   durable — resolves once the bytes are on disk
   *
   * Splitting the two is what lets the queue hold its lock only for the
   * in-memory mutation and take the fsync barrier *outside* the critical
   * section. Holding a lock across an fsync would serialise every writer
   * behind a millisecond-scale disk barrier and leave group commit with
   * nothing to batch.
   *
   * The sequence number is assigned synchronously, before any await, so the
   * order of calls is the order recorded in the log — which is what lets
   * `seq` serve as the queue's arrival clock.
   */
  appendNow(
    op: WalOp,
    fields: Omit<WalEntry, "seq" | "ts" | "op">,
  ): { entry: WalEntry; durable: Promise<WalEntry> } {
    if (this.closed) throw new Error("log is closed");

    const entry: WalEntry = { ...fields, op, seq: ++this.seq, ts: Date.now() };
    const line = JSON.stringify(entry) + "\n";

    const durable = new Promise<WalEntry>((resolve, reject) => {
      // Runs synchronously, so the entry is queued in sequence order.
      this.pending.push({ line, entry, resolve, reject });
      if (this.groupCommit) this.scheduleFlush();
      else void this.flush();
    });

    return { entry, durable };
  }

  /** Append and wait for durability. Convenience wrapper over `appendNow`. */
  append(op: WalOp, fields: Omit<WalEntry, "seq" | "ts" | "op">): Promise<WalEntry> {
    return this.appendNow(op, fields).durable;
  }

  /**
   * Defer the flush to the end of the current tick so every append issued by
   * concurrently-handled requests lands in one batch. `setImmediate` fires
   * after pending I/O callbacks, which is where the batch naturally fills up.
   */
  private scheduleFlush(): void {
    if (this.flushScheduled) return;
    this.flushScheduled = true;
    setImmediate(() => {
      this.flushScheduled = false;
      void this.flush();
    });
  }

  private flush(): Promise<void> {
    this.flushChain = this.flushChain.then(async () => {
      const batch = this.pending;
      if (batch.length === 0) return;
      this.pending = [];

      const data = batch.map((w) => w.line).join("");
      try {
        await this.writeRaw(data);
        if (this.useFsync) await this.fsyncRaw();
        for (const write of batch) write.resolve(write.entry);
      } catch (err) {
        for (const write of batch) write.reject(err as Error);
      }
    });
    return this.flushChain;
  }

  private writeRaw(data: string): Promise<void> {
    return new Promise((resolve, reject) => {
      fs.write(this.fd, data, (err) => (err ? reject(err) : resolve()));
    });
  }

  private fsyncRaw(): Promise<void> {
    return new Promise((resolve, reject) => {
      fs.fsync(this.fd, (err) => (err ? reject(err) : resolve()));
    });
  }

  /** Read the full history back from disk. Used by replay, never on the hot path. */
  async readAll(): Promise<WalEntry[]> {
    await this.flushChain;
    const raw = await fsp.readFile(this.filePath, "utf8");
    const entries: WalEntry[] = [];
    for (const line of raw.split("\n")) {
      const trimmed = line.trim();
      if (!trimmed) continue;
      try {
        entries.push(JSON.parse(trimmed) as WalEntry);
      } catch {
        /* torn tail, already handled at open() */
      }
    }
    return entries;
  }

  /**
   * Bound log growth without breaking replay.
   *
   * The naive move — delete everything that has been acked — is wrong here,
   * because acked messages are exactly what a replay wants to read back. So
   * compaction is driven by *retention*, not by consumption: an entry is kept
   * if it is still inside the retention window, or if it belongs to a message
   * that is still live. Everything else is genuinely unreachable and is
   * dropped. This is why Kafka can replay and a classic queue cannot.
   *
   * Original sequence numbers are preserved, since clients may be holding them
   * as replay cursors. The rewrite goes to a temp file and is renamed over the
   * original, so a crash mid-compaction leaves the old log intact.
   */
  async compact(liveMessageIds: Set<string>, retentionMs: number): Promise<{ before: number; after: number }> {
    await this.flushChain;
    const entries = await this.readAll();
    const cutoff = Date.now() - retentionMs;

    const kept = entries.filter((e) => e.ts >= cutoff || liveMessageIds.has(e.id));

    const tmpPath = `${this.filePath}.compact`;
    const body = kept.length ? kept.map((e) => JSON.stringify(e)).join("\n") + "\n" : "";

    // Write and fsync the replacement through a writable descriptor before the
    // rename, so the swap is only ever between two complete files. (fsync on a
    // read-only fd fails outright on Windows.)
    const tmpFd = fs.openSync(tmpPath, "w");
    try {
      fs.writeSync(tmpFd, body);
      fs.fsyncSync(tmpFd);
    } finally {
      fs.closeSync(tmpFd);
    }

    fs.closeSync(this.fd);
    await fsp.rename(tmpPath, this.filePath);
    this.fd = fs.openSync(this.filePath, "a");

    return { before: entries.length, after: kept.length };
  }

  async close(): Promise<void> {
    await this.flushChain;
    if (this.closed) return;
    this.closed = true;
    fs.closeSync(this.fd);
  }
}
