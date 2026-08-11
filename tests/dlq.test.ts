import assert from "node:assert/strict";
import { after, describe, it } from "node:test";
import * as fsp from "fs/promises";
import { openQueue, sleep, tempDir } from "./helpers";

describe("dead-letter queue", () => {
  const dirs: string[] = [];
  const scratch = async () => {
    const dir = await tempDir();
    dirs.push(dir);
    return dir;
  };

  after(async () => {
    for (const dir of dirs) await fsp.rm(dir, { recursive: true, force: true });
  });

  it("moves a poison message aside after maxAttempts failures", async () => {
    const queue = await openQueue(await scratch(), { maxAttempts: 3 });
    await queue.enqueue("poison");

    for (let attempt = 1; attempt <= 3; attempt++) {
      const message = await queue.dequeue();
      assert.ok(message, `attempt ${attempt} should receive the message`);
      await queue.nack(message.id);
    }

    const stats = queue.stats();
    assert.equal(stats.ready, 0, "the poison message no longer blocks the queue");
    assert.equal(stats.dead, 1);

    const dead = queue.listDead();
    assert.equal(dead[0].payload, "poison");
    assert.equal(dead[0].attempts, 3);
    await queue.close();
  });

  it("does not let a poison message starve healthy ones", async () => {
    const queue = await openQueue(await scratch(), { maxAttempts: 2 });
    await queue.enqueue("poison");
    await queue.enqueue("healthy");

    for (let attempt = 1; attempt <= 2; attempt++) {
      const message = await queue.dequeue();
      await queue.nack(message!.id);
    }

    const next = await queue.dequeue();
    assert.equal(next?.payload, "healthy", "the queue keeps making progress");
    await queue.close();
  });

  it("redrives dead letters back with a fresh attempt budget", async () => {
    const queue = await openQueue(await scratch(), { maxAttempts: 2 });
    await queue.enqueue("transient-failure");

    for (let attempt = 1; attempt <= 2; attempt++) {
      const message = await queue.dequeue();
      await queue.nack(message!.id);
    }
    assert.equal(queue.stats().dead, 1);

    assert.equal(await queue.redriveDead(), 1);
    assert.equal(queue.stats().dead, 0);

    const revived = await queue.dequeue();
    assert.equal(revived?.payload, "transient-failure");
    assert.equal(revived?.attempts, 0, "redrive resets the attempt counter");
    await queue.close();
  });

  it("counts an expired lease as a failed attempt", async () => {
    const queue = await openQueue(await scratch(), { maxAttempts: 5 });
    await queue.enqueue("abandoned");

    // Take the message and never ack it: the lease lapses and the sweeper
    // returns it, which is how a crashed consumer is handled at runtime.
    const message = await queue.dequeue({ visibilityTimeoutMs: 60 });
    assert.ok(message);
    assert.equal(queue.stats().inFlight, 1);

    await sleep(200);

    assert.equal(queue.stats().inFlight, 0, "the lease expired");
    const redelivered = await queue.dequeue();
    assert.equal(redelivered?.payload, "abandoned");
    assert.equal(redelivered?.attempts, 1);
    await queue.close();
  });

  it("keeps dead letters across a restart", async () => {
    const dir = await scratch();
    const before = await openQueue(dir, { maxAttempts: 1 });
    await before.enqueue("doomed");
    const message = await before.dequeue();
    await before.nack(message!.id);
    assert.equal(before.stats().dead, 1);
    await before.close();

    const after = await openQueue(dir, { maxAttempts: 1 });
    assert.equal(after.stats().dead, 1, "dead letters are durable too");
    assert.equal(after.listDead()[0].payload, "doomed");
    await after.close();
  });
});
