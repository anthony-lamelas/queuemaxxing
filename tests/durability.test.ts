import assert from "node:assert/strict";
import { after, describe, it } from "node:test";
import * as fsp from "fs/promises";
import { drain, openQueue, sleep, tempDir } from "./helpers";

/**
 * Requirement #1 in the brief: "data must be persisted, durable and protected
 * from application restarts".
 *
 * Closing a queue and reopening the same log file is exactly what a process
 * restart does, so these tests exercise the real recovery path rather than a
 * simulation of it.
 */
describe("durability across restarts", () => {
  const dirs: string[] = [];
  const scratch = async () => {
    const dir = await tempDir();
    dirs.push(dir);
    return dir;
  };

  after(async () => {
    for (const dir of dirs) await fsp.rm(dir, { recursive: true, force: true });
  });

  it("recovers messages, order and priority after a restart", async () => {
    const dir = await scratch();

    const before = await openQueue(dir, { mode: "fifo", priorityEnabled: true });
    await before.enqueue("low", { priority: 9 });
    await before.enqueue("high", { priority: 0 });
    await before.enqueue("mid", { priority: 5 });
    await before.close();

    const after = await openQueue(dir, { mode: "fifo", priorityEnabled: true });
    assert.equal(after.stats().ready, 3);
    assert.deepEqual(await drain(after), ["high", "mid", "low"]);
    await after.close();
  });

  it("does not resurrect messages that were acked before the restart", async () => {
    const dir = await scratch();

    const before = await openQueue(dir);
    await before.enqueue("consumed");
    await before.enqueue("survivor");
    const first = await before.dequeue();
    await before.ack(first!.id);
    await before.close();

    const after = await openQueue(dir);
    assert.equal(after.stats().ready, 1);
    assert.deepEqual(await drain(after), ["survivor"]);
    await after.close();
  });

  it("redelivers messages that were in flight when the process died", async () => {
    const dir = await scratch();

    const before = await openQueue(dir);
    await before.enqueue("mid-flight");
    const leased = await before.dequeue();
    assert.ok(leased, "message was handed to a consumer");
    // No ack: the consumer "crashed" holding the lease.
    await before.close();

    const after = await openQueue(dir);
    const stats = after.stats();
    assert.equal(stats.inFlight, 0, "leases do not survive a restart");
    assert.equal(stats.ready, 1, "the message is available again — at-least-once, not at-most-once");

    const redelivered = await after.dequeue();
    assert.equal(redelivered?.payload, "mid-flight");
    assert.equal(redelivered?.attempts, 1, "the failed attempt was counted");
    await after.close();
  });

  it("preserves pending delays across a restart", async () => {
    const dir = await scratch();

    const before = await openQueue(dir);
    await before.enqueue("scheduled", { delayMs: 250 });
    await before.close();

    const after = await openQueue(dir);
    assert.equal(after.stats().delayed, 1, "still delayed — the deadline is absolute, not relative to boot");
    assert.equal(await after.dequeue(), undefined);

    await sleep(300);
    const message = await after.dequeue();
    assert.equal(message?.payload, "scheduled");
    await after.close();
  });

  it("survives a hard restart with no clean shutdown", async () => {
    const dir = await scratch();

    // Write, then abandon the queue object without closing it — the process
    // equivalent of `kill -9`. Every acknowledged append is already fsync'd,
    // so nothing that was confirmed to a caller can be lost.
    const before = await openQueue(dir);
    for (let i = 0; i < 25; i++) await before.enqueue({ n: i });

    const after = await openQueue(dir);
    assert.equal(after.stats().ready, 25, "all confirmed writes survived an unclean exit");
    await after.close();
    await before.close();
  });
});
