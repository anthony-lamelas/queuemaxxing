import * as fs from "fs";
import * as fsp from "fs/promises";
import * as path from "path";
import { Queue } from "./queue";
import { DEFAULT_QUEUE_CONFIG, QueueConfig, QueueMode } from "./types";
import { WalOptions, WriteAheadLog } from "./wal";

export class QueueExistsError extends Error {
  constructor(name: string) {
    super(`queue "${name}" already exists`);
    this.name = "QueueExistsError";
  }
}

const VALID_NAME = /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$/;

/**
 * Owns every queue and its log file.
 *
 * Queue *definitions* are persisted too, in a small registry file. Without it a
 * restart would recover all the messages and then have nowhere to put them,
 * since a queue's ordering mode is part of its identity.
 *
 * One log per queue, rather than one shared log, so that a queue's history is
 * self-contained: compaction, replay and recovery all operate on a single file
 * without filtering out other queues' traffic.
 */
export class QueueManager {
  private readonly queues = new Map<string, Queue>();
  private readonly registryPath: string;
  private compactionTimer?: NodeJS.Timeout;

  private constructor(
    private readonly dataDir: string,
    private readonly walOptions: WalOptions,
  ) {
    this.registryPath = path.join(dataDir, "queues.json");
  }

  static async open(dataDir: string, walOptions: WalOptions = {}): Promise<QueueManager> {
    await fsp.mkdir(dataDir, { recursive: true });
    const manager = new QueueManager(dataDir, walOptions);
    await manager.restore();
    manager.startCompaction();
    return manager;
  }

  /** Rebuild every queue declared in the registry from its own log. */
  private async restore(): Promise<void> {
    if (!fs.existsSync(this.registryPath)) return;
    const raw = await fsp.readFile(this.registryPath, "utf8");
    if (!raw.trim()) return;

    const configs = JSON.parse(raw) as QueueConfig[];
    for (const config of configs) {
      const queue = await this.load(config);
      const { ready, delayed, inFlight, dead } = queue.stats();
      console.log(
        `recovered queue "${config.name}" (${config.mode}${config.priorityEnabled ? "+priority" : ""}): ` +
          `${ready} ready, ${delayed} delayed, ${inFlight} in-flight, ${dead} dead`,
      );
    }
  }

  private async persistRegistry(): Promise<void> {
    const configs = [...this.queues.values()].map((q) => q.config);
    const tmp = `${this.registryPath}.tmp`;
    await fsp.writeFile(tmp, JSON.stringify(configs, null, 2));
    await fsp.rename(tmp, this.registryPath);
  }

  private async load(config: QueueConfig): Promise<Queue> {
    const walPath = path.join(this.dataDir, `${config.name}.wal`);
    const { wal, entries, torn } = await WriteAheadLog.open(walPath, this.walOptions);
    if (torn) {
      console.warn(`queue "${config.name}": discarded a torn trailing log entry from an unclean shutdown`);
    }
    const queue = await Queue.recover(config, wal, entries);
    this.queues.set(config.name, queue);
    return queue;
  }

  async create(input: {
    name: string;
    mode?: QueueMode;
    priority?: boolean;
    maxAttempts?: number;
    retentionMs?: number;
    dedupWindowMs?: number;
    visibilityTimeoutMs?: number;
  }): Promise<Queue> {
    if (typeof input.name !== "string" || !VALID_NAME.test(input.name)) {
      throw new Error("name must be 1-64 chars of letters, digits, dash or underscore");
    }
    for (const field of ["maxAttempts", "retentionMs", "dedupWindowMs", "visibilityTimeoutMs"] as const) {
      const value = input[field];
      if (value !== undefined && (typeof value !== "number" || !Number.isFinite(value) || value < 0)) {
        throw new Error(`${field} must be a non-negative finite number`);
      }
    }
    if (this.queues.has(input.name)) throw new QueueExistsError(input.name);

    const config: QueueConfig = {
      ...DEFAULT_QUEUE_CONFIG,
      name: input.name,
      mode: input.mode === "lifo" ? "lifo" : "fifo",
      priorityEnabled: Boolean(input.priority),
      ...(input.maxAttempts !== undefined ? { maxAttempts: input.maxAttempts } : {}),
      ...(input.retentionMs !== undefined ? { retentionMs: input.retentionMs } : {}),
      ...(input.dedupWindowMs !== undefined ? { dedupWindowMs: input.dedupWindowMs } : {}),
      ...(input.visibilityTimeoutMs !== undefined ? { visibilityTimeoutMs: input.visibilityTimeoutMs } : {}),
    };

    const queue = await this.load(config);
    await this.persistRegistry();
    return queue;
  }

  get(name: string): Queue | undefined {
    return this.queues.get(name);
  }

  list(): Queue[] {
    return [...this.queues.values()];
  }

  async delete(name: string): Promise<boolean> {
    const queue = this.queues.get(name);
    if (!queue) return false;
    await queue.close();
    this.queues.delete(name);
    await this.persistRegistry();
    await fsp.rm(path.join(this.dataDir, `${name}.wal`), { force: true });
    return true;
  }

  /** Periodically trim logs down to the retention window. */
  private startCompaction(): void {
    this.compactionTimer = setInterval(() => void this.compactAll(), 60_000);
    this.compactionTimer.unref();
  }

  async compactAll(): Promise<Record<string, { before: number; after: number }>> {
    const results: Record<string, { before: number; after: number }> = {};
    for (const [name, queue] of this.queues) {
      results[name] = await queue.compact();
    }
    return results;
  }

  async closeAll(): Promise<void> {
    if (this.compactionTimer) clearInterval(this.compactionTimer);
    for (const queue of this.queues.values()) await queue.close();
    this.queues.clear();
  }
}
