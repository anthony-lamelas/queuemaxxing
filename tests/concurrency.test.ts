import assert from "node:assert/strict";
import { after, describe, it } from "node:test";
import * as fsp from "fs/promises";
import { openQueue, tempDir } from "./helpers";

/**
 * The concurrency requirement, stated as a falsifiable claim: under N
 * simultaneous consumers, every message is delivered to exactly one of them.
 *
 * The first test builds the bug on purpose so the second one means something.
 * Without a counter-example, "we handle concurrency" is an assertion; with
 * one, it is a result.
 */
describe("concurrency", () => {
  const dirs: string[] = [];
  const scratch = async () => {
    const dir = await tempDir();
    dirs.push(dir);
    return dir;
  };

  after(async () => {
    for (const dir of dirs) await fsp.rm(dir, { recursive: true, force: true });
  });

  it("demonstrates the interleaving bug that Node makes easy to write", async () => {
    /**
     * A queue written the obvious way: look at the head, persist the
     * reservation, then remove it. Every step is correct in isolation. The
     * defect is the `await` in the middle — the event loop switches to another
     * pending request there, and that request sees the same head.
     *
     * Single-threaded does not mean serialised.
     */
    class UnguardedQueue {
      private ready = [...Array(50).keys()];

      async dequeue(): Promise<number | undefined> {
        const head = this.ready[0]; // peek
        if (head === undefined) return undefined;
        await new Promise((resolve) => setImmediate(resolve)); // persist the lock
        this.ready.shift(); // pop
        return head;
      }
    }

    const unguarded = new UnguardedQueue();
    const delivered = (await Promise.all(Array.from({ length: 50 }, () => unguarded.dequeue()))).filter(
      (value): value is number => value !== undefined,
    );

    const distinct = new Set(delivered);
    assert.ok(
      distinct.size < delivered.length,
      "expected the unguarded implementation to double-deliver; if this ever passes, the counter-example is broken",
    );
  });

  it("delivers each message to exactly one of 200 simultaneous consumers", async () => {
    const queue = await openQueue(await scratch());

    const total = 200;
    await Promise.all(Array.from({ length: total }, (_, i) => queue.enqueue({ n: i })));

    // Fire every consumer at once: they all reach the reservation path within
    // the same tick, which is precisely the window the mutex closes.
    const results = await Promise.all(Array.from({ length: total }, () => queue.dequeue()));
    const received = results.filter((m): m is NonNullable<typeof m> => m !== undefined);

    const ids = new Set(received.map((m) => m.id));
    assert.equal(received.length, total, "every message should have been delivered");
    assert.equal(ids.size, total, "no message may be delivered twice");

    const payloads = new Set(received.map((m) => (m.payload as { n: number }).n));
    assert.equal(payloads.size, total, "no payload may be duplicated");

    await queue.close();
  });

  it("stays consistent when producers and consumers run against each other", async () => {
    const queue = await openQueue(await scratch());
    const total = 300;

    const producers = Array.from({ length: total }, (_, i) => queue.enqueue({ n: i }));
    const consumers = Array.from({ length: total }, () => queue.dequeue({ waitMs: 1500 }));

    const [, consumed] = await Promise.all([Promise.all(producers), Promise.all(consumers)]);
    const received = consumed.filter((m): m is NonNullable<typeof m> => m !== undefined);

    assert.equal(new Set(received.map((m) => m.id)).size, received.length, "no duplicate deliveries");
    assert.equal(received.length, total, "long-polling consumers should eventually receive everything");

    const stats = queue.stats();
    assert.equal(stats.ready, 0);
    assert.equal(stats.inFlight, total, "everything delivered is awaiting an ack");

    await queue.close();
  });

  it("never loses or duplicates a message under a concurrent ack/nack mix", async () => {
    const queue = await openQueue(await scratch(), { maxAttempts: 100 });
    const total = 100;
    await Promise.all(Array.from({ length: total }, (_, i) => queue.enqueue({ n: i })));

    const first = await Promise.all(Array.from({ length: total }, () => queue.dequeue()));
    const received = first.filter((m): m is NonNullable<typeof m> => m !== undefined);

    // Ack the evens, nack the odds, all at once.
    await Promise.all(
      received.map((m, i) => (i % 2 === 0 ? queue.ack(m.id) : queue.nack(m.id))),
    );

    const stats = queue.stats();
    assert.equal(stats.inFlight, 0, "every lease was resolved");
    assert.equal(stats.ready, total / 2, "nacked messages returned to the queue exactly once each");

    await queue.close();
  });
});
