import assert from "node:assert/strict";
import { after, describe, it } from "node:test";
import * as fsp from "fs/promises";
import { drain, openQueue, tempDir } from "./helpers";

/**
 * "How do you handle replay messages?" splits into two problems, and this file
 * covers both:
 *
 *   - accidental replay: a producer retries a send it never saw succeed
 *     -> dedup keys collapse it
 *   - deliberate replay: reprocess history on purpose after a bad deploy
 *     -> rewind from a log sequence number
 */
describe("replay", () => {
  const dirs: string[] = [];
  const scratch = async () => {
    const dir = await tempDir();
    dirs.push(dir);
    return dir;
  };

  after(async () => {
    for (const dir of dirs) await fsp.rm(dir, { recursive: true, force: true });
  });

  describe("accidental — producer retries", () => {
    it("collapses a repeated dedupKey into the original message", async () => {
      const queue = await openQueue(await scratch());

      const first = await queue.enqueue("charge-card", { dedupKey: "order-42" });
      const retry = await queue.enqueue("charge-card", { dedupKey: "order-42" });

      assert.equal(first.deduplicated, false);
      assert.equal(retry.deduplicated, true, "the retry is recognised, not enqueued again");
      assert.equal(retry.message.id, first.message.id, "the caller gets the original message back");
      assert.equal(queue.stats().ready, 1, "the card is charged once");
      await queue.close();
    });

    it("treats different keys as different messages", async () => {
      const queue = await openQueue(await scratch());
      await queue.enqueue("a", { dedupKey: "order-1" });
      await queue.enqueue("b", { dedupKey: "order-2" });
      assert.equal(queue.stats().ready, 2);
      await queue.close();
    });

    it("stops deduplicating once the window has passed", async () => {
      // A 1ms window: the second send is far outside it, so it is a genuinely
      // new message rather than a retry.
      const queue = await openQueue(await scratch(), { dedupWindowMs: 1 });
      await queue.enqueue("first", { dedupKey: "k" });
      await new Promise((resolve) => setTimeout(resolve, 20));
      const second = await queue.enqueue("second", { dedupKey: "k" });

      assert.equal(second.deduplicated, false);
      assert.equal(queue.stats().ready, 2);
      await queue.close();
    });

    it("survives a restart without forgetting what it already accepted", async () => {
      const dir = await scratch();
      const before = await openQueue(dir);
      await before.enqueue("charge-card", { dedupKey: "order-99" });
      await before.close();

      const after = await openQueue(dir);
      const retry = await after.enqueue("charge-card", { dedupKey: "order-99" });
      assert.equal(retry.deduplicated, true, "dedup state is rebuilt from the log");
      assert.equal(after.stats().ready, 1);
      await after.close();
    });
  });

  describe("deliberate — rewind and reprocess", () => {
    it("re-delivers already-acked messages from a sequence number", async () => {
      const queue = await openQueue(await scratch());
      await queue.enqueue("event-1");
      await queue.enqueue("event-2");
      await queue.enqueue("event-3");

      // Process everything, the way a healthy consumer would.
      assert.deepEqual(await drain(queue), ["event-1", "event-2", "event-3"]);
      assert.equal(queue.stats().ready, 0);

      // A bug is discovered. Rewind to the beginning and run it all again —
      // possible only because acked history is retained, not deleted.
      const result = await queue.replay(1);
      assert.equal(result.replayed, 3);
      assert.deepEqual(await drain(queue), ["event-1", "event-2", "event-3"]);
      await queue.close();
    });

    it("replays a bounded range rather than everything", async () => {
      const queue = await openQueue(await scratch());
      const a = await queue.enqueue("event-1");
      const b = await queue.enqueue("event-2");
      await queue.enqueue("event-3");
      await drain(queue);

      const result = await queue.replay(a.message.seq, b.message.seq);
      assert.equal(result.replayed, 2);
      assert.deepEqual(await drain(queue), ["event-1", "event-2"]);
      await queue.close();
    });

    it("injects replays as new messages that point back at the original", async () => {
      const queue = await openQueue(await scratch());
      const original = await queue.enqueue("event");
      await drain(queue);

      const result = await queue.replay(1);
      const replayed = result.messages[0];

      assert.notEqual(replayed.id, original.message.id, "history is never rewritten");
      assert.equal(replayed.replayOf, original.message.id, "the lineage is recorded");
      await queue.close();
    });

    it("does not replay replays, so rewinding twice is not exponential", async () => {
      const queue = await openQueue(await scratch());
      await queue.enqueue("event");
      await drain(queue);

      await queue.replay(1);
      await drain(queue);
      const second = await queue.replay(1);

      assert.equal(second.replayed, 1, "only the original is a replay source");
      await queue.close();
    });
  });
});
