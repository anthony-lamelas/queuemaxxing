import assert from "node:assert/strict";
import { after, describe, it } from "node:test";
import * as fsp from "fs/promises";
import * as path from "path";
import { WriteAheadLog } from "../src/wal";
import { sleep, tempDir } from "./helpers";

describe("write-ahead log", () => {
  const dirs: string[] = [];
  const scratch = async () => {
    const dir = await tempDir();
    dirs.push(dir);
    return dir;
  };

  after(async () => {
    for (const dir of dirs) await fsp.rm(dir, { recursive: true, force: true });
  });

  it("assigns strictly increasing sequence numbers in call order", async () => {
    const file = path.join(await scratch(), "seq.wal");
    const { wal } = await WriteAheadLog.open(file);

    // Issued concurrently: sequence is assigned synchronously at call time, so
    // the log order matches the call order even though the writes are batched.
    const entries = await Promise.all(
      Array.from({ length: 100 }, (_, i) => wal.append("enqueue", { id: `m${i}`, payload: i })),
    );

    assert.deepEqual(
      entries.map((e) => e.seq),
      Array.from({ length: 100 }, (_, i) => i + 1),
    );
    await wal.close();
  });

  it("group-commits concurrent appends into one durable batch", async () => {
    const file = path.join(await scratch(), "batch.wal");
    const { wal } = await WriteAheadLog.open(file);

    await Promise.all(Array.from({ length: 500 }, (_, i) => wal.append("enqueue", { id: `m${i}` })));
    await wal.close();

    const lines = (await fsp.readFile(file, "utf8")).trim().split("\n");
    assert.equal(lines.length, 500, "every append is present exactly once");

    // Batching must never interleave partial lines: each one is valid JSON.
    for (const line of lines) assert.doesNotThrow(() => JSON.parse(line));
  });

  it("discards a torn trailing line left by a crash mid-write", async () => {
    const file = path.join(await scratch(), "torn.wal");
    const { wal } = await WriteAheadLog.open(file);
    await wal.append("enqueue", { id: "a", payload: 1 });
    await wal.append("enqueue", { id: "b", payload: 2 });
    await wal.close();

    // Simulate a power cut halfway through a third append.
    await fsp.appendFile(file, '{"seq":3,"ts":1,"op":"enq');

    const reopened = await WriteAheadLog.open(file);
    assert.equal(reopened.torn, true, "the tear is detected, not silently ignored");
    assert.equal(reopened.entries.length, 2, "committed entries survive");
    assert.deepEqual(reopened.entries.map((e) => e.id), ["a", "b"]);
    await reopened.wal.close();
  });

  it("refuses to silently heal corruption in the middle of the log", async () => {
    const file = path.join(await scratch(), "corrupt.wal");
    const { wal } = await WriteAheadLog.open(file);
    await wal.append("enqueue", { id: "a" });
    await wal.append("enqueue", { id: "b" });
    await wal.close();

    const raw = await fsp.readFile(file, "utf8");
    const lines = raw.trim().split("\n");
    await fsp.writeFile(file, `${lines[0]}\nNOT VALID JSON\n${lines[1]}\n`);

    await assert.rejects(() => WriteAheadLog.open(file), /corrupt entry at line 2/);
  });

  it("compacts away history outside the retention window but keeps live messages", async () => {
    const file = path.join(await scratch(), "compact.wal");
    const { wal } = await WriteAheadLog.open(file);

    await wal.append("enqueue", { id: "done", payload: "processed" });
    await wal.append("ack", { id: "done" });
    await wal.append("enqueue", { id: "pending", payload: "still here" });

    // Let those entries age past the retention window we're about to apply.
    await sleep(40);

    const result = await wal.compact(new Set(["pending"]), 20);
    assert.equal(result.before, 3);
    assert.equal(result.after, 1, "only the live message's history is retained");

    const remaining = await wal.readAll();
    assert.deepEqual(remaining.map((e) => e.id), ["pending"]);
    await wal.close();
  });

  it("keeps acked history inside the retention window so replay still works", async () => {
    const file = path.join(await scratch(), "retain.wal");
    const { wal } = await WriteAheadLog.open(file);

    await wal.append("enqueue", { id: "done", payload: "processed" });
    await wal.append("ack", { id: "done" });

    // Generous window: nothing has aged out, so the acked message stays
    // readable. This is the property that makes rewind-replay possible.
    const result = await wal.compact(new Set(), 60_000);
    assert.equal(result.after, 2, "acked history is retained, not deleted on consume");
    await wal.close();
  });

  it("preserves original sequence numbers through compaction", async () => {
    const file = path.join(await scratch(), "seq-stable.wal");
    const { wal } = await WriteAheadLog.open(file);
    for (let i = 0; i < 5; i++) await wal.append("enqueue", { id: `m${i}` });

    await wal.compact(new Set(["m0", "m1", "m2", "m3", "m4"]), 60_000);
    const entries = await wal.readAll();

    // Clients hold sequence numbers as replay cursors; renumbering would
    // silently invalidate them.
    assert.deepEqual(entries.map((e) => e.seq), [1, 2, 3, 4, 5]);
    await wal.close();
  });
});
