/**
 * Binary heap with a caller-supplied comparator.
 *
 * This is the whole trick behind the "frankenstein" requirement. FIFO, LIFO,
 * priority-FIFO and priority-LIFO are not four implementations — they are one
 * heap handed four different comparators. Delay is the same heap ordered by
 * `availableAt` instead. Adding a fifth ordering mode is a comparator, not a
 * subsystem.
 */
export class BinaryHeap<T> {
  private items: T[] = [];

  /** `less(a, b)` must return true when `a` should be delivered before `b`. */
  constructor(private readonly less: (a: T, b: T) => boolean) {}

  get size(): number {
    return this.items.length;
  }

  peek(): T | undefined {
    return this.items[0];
  }

  push(item: T): void {
    this.items.push(item);
    this.siftUp(this.items.length - 1);
  }

  pop(): T | undefined {
    if (this.items.length === 0) return undefined;
    const top = this.items[0];
    const last = this.items.pop() as T;
    if (this.items.length > 0) {
      this.items[0] = last;
      this.siftDown(0);
    }
    return top;
  }

  /** Remove the first item matching `predicate`. O(n); only used off the hot path. */
  removeFirst(predicate: (item: T) => boolean): T | undefined {
    const index = this.items.findIndex(predicate);
    if (index === -1) return undefined;
    const removed = this.items[index];
    const last = this.items.pop() as T;
    if (index < this.items.length) {
      this.items[index] = last;
      this.siftDown(index);
      this.siftUp(index);
    }
    return removed;
  }

  /** Unordered snapshot. Cheap; callers that need delivery order must sort. */
  snapshot(): T[] {
    return [...this.items];
  }

  /**
   * Items in the exact order `pop()` would return them. O(n log n) because it
   * drains a copy of the heap — used by the UI's queue preview, never by the
   * delivery path.
   */
  ordered(): T[] {
    const copy = new BinaryHeap<T>(this.less);
    copy.items = [...this.items];
    const out: T[] = [];
    for (;;) {
      const next = copy.pop();
      if (next === undefined) break;
      out.push(next);
    }
    return out;
  }

  private siftUp(index: number): void {
    while (index > 0) {
      const parent = (index - 1) >> 1;
      if (!this.less(this.items[index], this.items[parent])) break;
      this.swap(index, parent);
      index = parent;
    }
  }

  private siftDown(index: number): void {
    const length = this.items.length;
    for (;;) {
      const left = 2 * index + 1;
      const right = left + 1;
      let best = index;
      if (left < length && this.less(this.items[left], this.items[best])) best = left;
      if (right < length && this.less(this.items[right], this.items[best])) best = right;
      if (best === index) break;
      this.swap(index, best);
      index = best;
    }
  }

  private swap(a: number, b: number): void {
    const tmp = this.items[a];
    this.items[a] = this.items[b];
    this.items[b] = tmp;
  }
}
