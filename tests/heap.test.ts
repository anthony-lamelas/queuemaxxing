import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { BinaryHeap } from "../src/heap";

describe("binary heap", () => {
  it("pops in comparator order", () => {
    const heap = new BinaryHeap<number>((a, b) => a < b);
    for (const n of [5, 3, 9, 1, 7, 1]) heap.push(n);

    const out: number[] = [];
    for (;;) {
      const next = heap.pop();
      if (next === undefined) break;
      out.push(next);
    }
    assert.deepEqual(out, [1, 1, 3, 5, 7, 9]);
  });

  it("reverses when the comparator reverses — the FIFO/LIFO mechanism", () => {
    const descending = new BinaryHeap<number>((a, b) => a > b);
    for (const n of [5, 3, 9, 1]) descending.push(n);
    assert.deepEqual(descending.ordered(), [9, 5, 3, 1]);
  });

  it("sorts on a compound key, priority first then sequence", () => {
    type Item = { priority: number; seq: number };
    const heap = new BinaryHeap<Item>((a, b) =>
      a.priority !== b.priority ? a.priority < b.priority : a.seq < b.seq,
    );
    heap.push({ priority: 1, seq: 2 });
    heap.push({ priority: 0, seq: 5 });
    heap.push({ priority: 1, seq: 1 });
    heap.push({ priority: 0, seq: 3 });

    assert.deepEqual(heap.ordered(), [
      { priority: 0, seq: 3 },
      { priority: 0, seq: 5 },
      { priority: 1, seq: 1 },
      { priority: 1, seq: 2 },
    ]);
  });

  it("ordered() does not consume the heap", () => {
    const heap = new BinaryHeap<number>((a, b) => a < b);
    for (const n of [3, 1, 2]) heap.push(n);

    assert.deepEqual(heap.ordered(), [1, 2, 3]);
    assert.equal(heap.size, 3, "preview must not drain the queue");
    assert.deepEqual(heap.ordered(), [1, 2, 3]);
  });

  it("removes an arbitrary item and keeps the heap valid", () => {
    const heap = new BinaryHeap<number>((a, b) => a < b);
    for (const n of [5, 3, 9, 1, 7]) heap.push(n);

    assert.equal(heap.removeFirst((n) => n === 3), 3);
    assert.equal(heap.removeFirst((n) => n === 404), undefined);
    assert.deepEqual(heap.ordered(), [1, 5, 7, 9]);
  });

  it("handles empty and single-item heaps", () => {
    const heap = new BinaryHeap<number>((a, b) => a < b);
    assert.equal(heap.pop(), undefined);
    assert.equal(heap.peek(), undefined);

    heap.push(42);
    assert.equal(heap.peek(), 42);
    assert.equal(heap.pop(), 42);
    assert.equal(heap.size, 0);
  });

  it("stays correct under a randomised workload", () => {
    const heap = new BinaryHeap<number>((a, b) => a < b);
    const reference: number[] = [];
    for (let i = 0; i < 1000; i++) {
      const value = Math.floor(Math.random() * 10_000);
      heap.push(value);
      reference.push(value);
    }
    reference.sort((a, b) => a - b);
    assert.deepEqual(heap.ordered(), reference);
  });
});
