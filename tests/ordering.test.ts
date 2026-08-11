import assert from "node:assert/strict";
import { after, describe, it } from "node:test";
import * as fsp from "fs/promises";
import { drain, openQueue, tempDir } from "./helpers";

/**
 * Proves the central claim: all four ordering modes are the same engine with a
 * different comparator. Each block below changes only the queue config.
 */
describe("ordering modes", () => {
  const dirs: string[] = [];
  const scratch = async () => {
    const dir = await tempDir();
    dirs.push(dir);
    return dir;
  };

  after(async () => {
    for (const dir of dirs) await fsp.rm(dir, { recursive: true, force: true });
  });

  it("FIFO delivers in arrival order", async () => {
    const queue = await openQueue(await scratch(), { mode: "fifo", priorityEnabled: false });
    for (const n of [1, 2, 3, 4]) await queue.enqueue(n);

    assert.deepEqual(await drain(queue), [1, 2, 3, 4]);
    await queue.close();
  });

  it("LIFO delivers in reverse arrival order", async () => {
    const queue = await openQueue(await scratch(), { mode: "lifo", priorityEnabled: false });
    for (const n of [1, 2, 3, 4]) await queue.enqueue(n);

    assert.deepEqual(await drain(queue), [4, 3, 2, 1]);
    await queue.close();
  });

  it("priority FIFO: priority wins, arrival order breaks ties", async () => {
    const queue = await openQueue(await scratch(), { mode: "fifo", priorityEnabled: true });
    await queue.enqueue("low-first", { priority: 9 });
    await queue.enqueue("high-first", { priority: 0 });
    await queue.enqueue("low-second", { priority: 9 });
    await queue.enqueue("high-second", { priority: 0 });

    // Both priority-0 messages come first, and among equals the older wins.
    assert.deepEqual(await drain(queue), ["high-first", "high-second", "low-first", "low-second"]);
    await queue.close();
  });

  it("priority LIFO: priority wins, newest breaks ties", async () => {
    const queue = await openQueue(await scratch(), { mode: "lifo", priorityEnabled: true });
    await queue.enqueue("low-first", { priority: 9 });
    await queue.enqueue("high-first", { priority: 0 });
    await queue.enqueue("low-second", { priority: 9 });
    await queue.enqueue("high-second", { priority: 0 });

    assert.deepEqual(await drain(queue), ["high-second", "high-first", "low-second", "low-first"]);
    await queue.close();
  });

  it("ignores priority entirely when the queue is not a priority queue", async () => {
    const queue = await openQueue(await scratch(), { mode: "fifo", priorityEnabled: false });
    await queue.enqueue("first", { priority: 99 });
    await queue.enqueue("second", { priority: 0 });

    assert.deepEqual(await drain(queue), ["first", "second"]);
    await queue.close();
  });
});
