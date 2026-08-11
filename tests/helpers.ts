import * as fsp from "fs/promises";
import * as os from "os";
import * as path from "path";
import { Queue } from "../src/queue";
import { DEFAULT_QUEUE_CONFIG, QueueConfig } from "../src/types";
import { WalOptions, WriteAheadLog } from "../src/wal";

export async function tempDir(): Promise<string> {
  return fsp.mkdtemp(path.join(os.tmpdir(), "queuemaxxing-test-"));
}

/**
 * Open (or reopen) a queue backed by a real log file in `dir`. Reopening the
 * same name in the same directory is exactly what a process restart does,
 * which is how the durability tests simulate a crash.
 */
export async function openQueue(
  dir: string,
  overrides: Partial<QueueConfig> = {},
  walOptions: WalOptions = {},
): Promise<Queue> {
  const config: QueueConfig = {
    ...DEFAULT_QUEUE_CONFIG,
    name: "test",
    mode: "fifo",
    priorityEnabled: false,
    ...overrides,
  };
  const walPath = path.join(dir, `${config.name}.wal`);
  const { wal, entries } = await WriteAheadLog.open(walPath, walOptions);
  return Queue.recover(config, wal, entries);
}

export const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** Drain a queue to completion, acking as it goes, and return the payloads in order. */
export async function drain(queue: Queue): Promise<unknown[]> {
  const out: unknown[] = [];
  for (;;) {
    const message = await queue.dequeue();
    if (!message) break;
    out.push(message.payload);
    await queue.ack(message.id);
  }
  return out;
}
