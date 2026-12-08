import * as assert from 'node:assert';

import type { TaskQueue, Task } from '.';

// Power-of-two initial capacity so index wrapping is a bitmask. The queue grows
// by doubling only when full, so the backing store stays within 2x of the
// peak backlog and every head operation is O(1) instead of Array.shift()'s
// O(length) element move.
const kInitialCapacity = 256;

export class ArrayTaskQueue implements TaskQueue {
  #buffer: Array<Task | undefined> = new Array<Task | undefined>(kInitialCapacity);
  #mask: number = kInitialCapacity - 1;
  // Logical order is buffer[head], buffer[(head + 1) & mask], ...
  #head: number = 0;
  #size: number = 0;

  get size (): number {
    return this.#size;
  }

  // Current backing-store capacity (power of two). Exposed for memory
  // accounting/benchmarks; the queue never retains more than ~2x the peak
  // backlog in slots.
  get capacity (): number {
    return this.#capacity();
  }

  #capacity (): number {
    return this.#mask + 1;
  }

  #grow (): void {
    const capacity = this.#capacity();
    const newCapacity = capacity * 2;
    const next: Array<Task | undefined> = new Array<Task | undefined>(newCapacity);
    for (let i = 0; i < this.#size; i++) {
      next[i] = this.#buffer[(this.#head + i) & this.#mask];
    }
    this.#buffer = next;
    this.#mask = newCapacity - 1;
    this.#head = 0;
  }

  push (task: Task): void {
    if (this.#size === this.#capacity()) {
      this.#grow();
    }
    const tail = (this.#head + this.#size) & this.#mask;
    this.#buffer[tail] = task;
    this.#size++;
  }

  unshift (task: Task): void {
    if (this.#size === this.#capacity()) {
      this.#grow();
    }
    this.#head = (this.#head - 1) & this.#mask;
    this.#buffer[this.#head] = task;
    this.#size++;
  }

  shift (): Task | null {
    if (this.#size === 0) {
      return null;
    }
    const task = this.#buffer[this.#head] as Task;
    // Release the reference so shifted tasks can be collected even while the
    // backing array is retained.
    this.#buffer[this.#head] = undefined;
    this.#head = (this.#head + 1) & this.#mask;
    this.#size--;
    return task;
  }

  remove (task: Task): void {
    let offset = -1;
    for (let i = 0; i < this.#size; i++) {
      if (this.#buffer[(this.#head + i) & this.#mask] === task) {
        offset = i;
        break;
      }
    }
    assert.notStrictEqual(offset, -1);

    // Close the gap by moving the following items one slot toward the head.
    // Removal is the rare abort path, so this O(size) scan-and-shift is fine;
    // the hot shift/push/unshift paths stay O(1).
    for (let i = offset; i < this.#size - 1; i++) {
      const destination = (this.#head + i) & this.#mask;
      const source = (this.#head + i + 1) & this.#mask;
      this.#buffer[destination] = this.#buffer[source];
    }
    const lastOccupied = (this.#head + this.#size - 1) & this.#mask;
    this.#buffer[lastOccupied] = undefined;
    this.#size--;
  }
}
