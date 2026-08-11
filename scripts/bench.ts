/**
 * Quantifies what group commit buys.
 *
 * fsync is a disk barrier costing on the order of a millisecond. Paying it per
 * message caps throughput at roughly 1/fsync_latency. Batching every append
 * that arrives in the same event-loop tick into one write + one fsync amortises
 * that cost across the whole batch, which is why the two numbers below differ
 * by more than an order of magnitude.
 *
 *   npm run bench
 */
import * as fsp from "fs/promises";
import * as os from "os";
import * as path from "path";
import { Queue } from "../src/queue";
import { DEFAULT_QUEUE_CONFIG } from "../src/types";
import { WriteAheadLog } from "../src/wal";

const OPS = 5_000;

function rate(ops: number, ms: number): string {
  return `${Math.round(ops / (ms / 1000)).toLocaleString()} ops/sec`;
}

/**
 * Group commit only helps when writes actually overlap — a batch of one is
 * just an fsync. So the honest comparison is not "flag on vs flag off", it is
 * one writer at a time (each paying its own barrier) versus many concurrent
 * writers sharing one.
 */
async function benchWal(
  label: string,
  mode: "sequential" | "concurrent",
  ops: number,
): Promise<number> {
  const dir = await fsp.mkdtemp(path.join(os.tmpdir(), "qmax-bench-"));
  const { wal } = await WriteAheadLog.open(path.join(dir, "bench.wal"), {
    groupCommit: mode === "concurrent",
  });

  const started = performance.now();
  if (mode === "concurrent") {
    // What a busy HTTP server produces: many in-flight appends per tick.
    await Promise.all(
      Array.from({ length: ops }, (_, i) => wal.append("enqueue", { id: `m${i}`, payload: { i } })),
    );
  } else {
    // One writer, fully awaited: nothing to batch, so every append pays fsync.
    for (let i = 0; i < ops; i++) {
      await wal.append("enqueue", { id: `m${i}`, payload: { i } });
    }
  }
  const elapsed = performance.now() - started;

  await wal.close();
  await fsp.rm(dir, { recursive: true, force: true });

  console.log(`  ${label.padEnd(38)} ${rate(ops, elapsed).padStart(16)}   (${elapsed.toFixed(0)}ms)`);
  return ops / (elapsed / 1000);
}

async function benchQueue(): Promise<void> {
  const dir = await fsp.mkdtemp(path.join(os.tmpdir(), "qmax-bench-q-"));
  const { wal, entries } = await WriteAheadLog.open(path.join(dir, "q.wal"));
  const queue = await Queue.recover(
    { ...DEFAULT_QUEUE_CONFIG, name: "q", mode: "fifo", priorityEnabled: true },
    wal,
    entries,
  );

  const enqueueStart = performance.now();
  await Promise.all(
    Array.from({ length: OPS }, (_, i) => queue.enqueue({ i }, { priority: i % 10 })),
  );
  const enqueueMs = performance.now() - enqueueStart;
  console.log(`  ${"enqueue (durable, priority)".padEnd(34)} ${rate(OPS, enqueueMs).padStart(18)}   (${enqueueMs.toFixed(0)}ms)`);

  const dequeueStart = performance.now();
  const messages = await Promise.all(Array.from({ length: OPS }, () => queue.dequeue()));
  const dequeueMs = performance.now() - dequeueStart;
  console.log(`  ${"dequeue (durable lease)".padEnd(34)} ${rate(OPS, dequeueMs).padStart(18)}   (${dequeueMs.toFixed(0)}ms)`);

  const ackStart = performance.now();
  await Promise.all(messages.map((m) => queue.ack(m!.id)));
  const ackMs = performance.now() - ackStart;
  console.log(`  ${"ack".padEnd(34)} ${rate(OPS, ackMs).padStart(18)}   (${ackMs.toFixed(0)}ms)`);

  // Sanity: a benchmark that silently dropped messages would be meaningless.
  const delivered = new Set(messages.map((m) => m!.id));
  if (delivered.size !== OPS) throw new Error(`benchmark lost messages: ${delivered.size}/${OPS}`);

  // Recovery time matters: it is the startup cost after a restart.
  await queue.close();
  const recoverStart = performance.now();
  const reopened = await WriteAheadLog.open(path.join(dir, "q.wal"));
  const recovered = await Queue.recover(
    { ...DEFAULT_QUEUE_CONFIG, name: "q", mode: "fifo", priorityEnabled: true },
    reopened.wal,
    reopened.entries,
  );
  const recoverMs = performance.now() - recoverStart;
  console.log(
    `  ${"replay log on boot".padEnd(34)} ${rate(reopened.entries.length, recoverMs).padStart(18)}   ` +
      `(${reopened.entries.length.toLocaleString()} entries in ${recoverMs.toFixed(0)}ms)`,
  );

  await recovered.close();
  await fsp.rm(dir, { recursive: true, force: true });
}

async function main() {
  console.log(`\nqueuemaxxing benchmark — ${OPS.toLocaleString()} operations each`);
  console.log(`node ${process.version} on ${os.platform()} ${os.arch()}, ${os.cpus()[0]?.model?.trim()}\n`);

  console.log("write-ahead log durability");
  // One-at-a-time fsync is genuinely slow, so use a smaller sample to stay quick.
  const sequentialRate = await benchWal("sequential writer, one fsync each", "sequential", 500);
  const concurrentRate = await benchWal("concurrent writers, group commit", "concurrent", OPS);
  console.log(`\n  group commit speedup under concurrency: ${(concurrentRate / sequentialRate).toFixed(0)}x\n`);

  console.log("queue operations");
  await benchQueue();
  console.log();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
