import assert from "node:assert/strict";
import { after, describe, it } from "node:test";
import * as fsp from "fs/promises";
import { drain, openQueue, sleep, tempDir } from "./helpers";

describe("delay", () => {
  const dirs: string[] = [];
  const scratch = async () => {
    const dir = await tempDir();
    dirs.push(dir);
    return dir;
  };

  after(async () => {
    for (const dir of dirs) await fsp.rm(dir, { recursive: true, force: true });
  });

  it("hides a message until its delay elapses", async () => {
    const queue = await openQueue(await scratch());
    await queue.enqueue("later", { delayMs: 150 });

    assert.equal(await queue.dequeue(), undefined, "must be invisible before the delay elapses");
    assert.equal(queue.stats().delayed, 1);

    await sleep(200);

    const message = await queue.dequeue();
    assert.equal(message?.payload, "later");
    await queue.close();
  });

  it("delivers a ready message ahead of a delayed one regardless of priority", async () => {
    const queue = await openQueue(await scratch(), { priorityEnabled: true });
    // The delayed message outranks on priority but is not yet visible, so
    // visibility is enforced before ordering is even consulted.
    await queue.enqueue("urgent-but-delayed", { priority: 0, delayMs: 150 });
    await queue.enqueue("ordinary-but-ready", { priority: 5 });

    const first = await queue.dequeue();
    assert.equal(first?.payload, "ordinary-but-ready");
    await queue.ack(first!.id);

    await sleep(200);
    const second = await queue.dequeue();
    assert.equal(second?.payload, "urgent-but-delayed");
    await queue.close();
  });

  it("composes delay with priority LIFO — the full frankenstein", async () => {
    const queue = await openQueue(await scratch(), { mode: "lifo", priorityEnabled: true });
    await queue.enqueue("a", { priority: 5, delayMs: 100 });
    await queue.enqueue("b", { priority: 0, delayMs: 100 });
    await queue.enqueue("c", { priority: 0, delayMs: 100 });

    assert.equal(await queue.dequeue(), undefined, "all three are still delayed");
    await sleep(180);

    // Once visible: priority 0 first, and among equals LIFO prefers the newest.
    assert.deepEqual(await drain(queue), ["c", "b", "a"]);
    await queue.close();
  });

  it("long-polls until a message arrives instead of returning empty", async () => {
    const queue = await openQueue(await scratch());

    const started = Date.now();
    const pending = queue.dequeue({ waitMs: 2000 });
    setTimeout(() => void queue.enqueue("arrived-late"), 120);

    const message = await pending;
    const waited = Date.now() - started;

    assert.equal(message?.payload, "arrived-late");
    assert.ok(waited >= 100, `should have waited for the message, waited ${waited}ms`);
    assert.ok(waited < 1500, `should have woken on enqueue, not on timeout (waited ${waited}ms)`);
    await queue.close();
  });
});
