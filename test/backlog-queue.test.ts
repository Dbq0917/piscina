import * as assert from 'node:assert/strict';
import { test } from 'node:test';
import { resolve } from 'node:path';

import Piscina, { ArrayTaskQueue } from '..';

const addFixture = resolve(__dirname, '..', 'benchmark', 'fixtures', 'add.js');
const gateFixture = resolve(__dirname, 'fixtures', 'wait-until-released.js');

test('ArrayTaskQueue keeps exact FIFO accounting and O(1) head behavior at 20k backlog', () => {
  const queue = new ArrayTaskQueue();

  for (let i = 0; i < 20000; i++) {
    queue.push({ i } as any);
  }
  assert.equal(queue.size, 20000);

  assert.equal((queue.shift() as any).i, 0);
  assert.equal((queue.shift() as any).i, 1);
  assert.equal((queue.shift() as any).i, 2);
  assert.equal(queue.size, 19997);

  // unshift keeps its head-of-line priority semantics.
  queue.unshift({ i: -1 } as any);
  assert.equal((queue.shift() as any).i, -1);

  const started = performance.now();
  for (let expected = 3; expected < 20000; expected++) {
    assert.equal((queue.shift() as any).i, expected);
  }
  const drainMs = performance.now() - started;

  assert.equal(queue.size, 0);
  assert.equal(queue.shift(), null);
  // The ring queue drains 20k items in a few milliseconds even on a loaded
  // machine; the quantitative depth-latency gate lives in
  // benchmark/queue/backlog-load.js.
  assert.ok(drainMs < 1000, `draining 20k shifts took ${drainMs}ms`);
});

test('backlog count only includes undispatched tasks when a 20k burst is submitted', async () => {
  const queue = new ArrayTaskQueue();
  const pool = new Piscina({
    filename: addFixture,
    minThreads: 4,
    maxThreads: 4,
    taskQueue: queue
  });

  const promises: Promise<number>[] = [];
  for (let i = 0; i < 20000; i++) {
    promises.push(pool.run({ a: i, b: 0 }));
  }

  // The four warm workers receive the first four tasks during the synchronous
  // submission burst; everything else is still an undispatched backlog item.
  assert.equal(queue.size, 19996);

  const results = await Promise.all(promises);
  const sum = results.reduce((total, value) => total + value, 0);
  assert.equal(sum, (20000 * 19999) / 2);
  assert.equal(queue.size, 0);
  assert.equal(pool.queueSize, 0);

  await pool.destroy();
});

test('maxQueue rejects only once undispatched backlog reaches the limit with ArrayTaskQueue', async () => {
  const gates = new Int32Array(new SharedArrayBuffer(2 * Int32Array.BYTES_PER_ELEMENT));
  Atomics.store(gates, 0, 1); // READY_GATE open so the worker boots immediately

  const queue = new ArrayTaskQueue();
  const pool = new Piscina({
    filename: gateFixture,
    minThreads: 1,
    maxThreads: 1,
    maxQueue: 2,
    taskQueue: queue,
    workerData: gates.buffer
  });

  try {
    // Occupy the single worker; this task is dispatched straight away.
    const held = pool.run({ hold: true });

    const firstQueued = pool.run({});
    const secondQueued = pool.run({});
    assert.equal(queue.size, 2);

    // The third queued task exceeds maxQueue and is rejected; rejected tasks
    // are never counted in the backlog.
    const rejected = pool.run({});
    await assert.rejects(rejected, { code: 'PISCINA_ERR_TASK_QUEUE_LIMIT' });
    assert.equal(queue.size, 2);

    // Release the held task; the two queued tasks then run on the same worker.
    Atomics.store(gates, 1, 1); // TASK_GATE
    Atomics.notify(gates, 1, Infinity);

    const heldThreadId = await held;
    const firstThreadId = await firstQueued;
    const secondThreadId = await secondQueued;
    assert.equal(firstThreadId, heldThreadId);
    assert.equal(secondThreadId, heldThreadId);
  } finally {
    Atomics.store(gates, 1, 1);
    Atomics.notify(gates, 1, Infinity);
    await pool.destroy();
  }
});

test('an abortable task still gets a whole thread under the O(1) default selector', async () => {
  const gates = new Int32Array(new SharedArrayBuffer(2 * Int32Array.BYTES_PER_ELEMENT));
  Atomics.store(gates, 0, 1); // READY_GATE open

  const pool = new Piscina({
    filename: gateFixture,
    minThreads: 2,
    maxThreads: 2,
    concurrentTasksPerWorker: 2,
    taskQueue: new ArrayTaskQueue(),
    workerData: gates.buffer
  });

  const controller = new AbortController();
  try {
    // Warm both workers and learn their thread ids.
    await pool.run({});

    // One non-abortable task occupies worker A (usage 1 of 2 allowed).
    const heldOnA = pool.run({ hold: true });

    // The abortable probe must not share worker A even though the worker has
    // spare concurrency capacity: abortable tasks require usage === 0.
    const probe = pool.run({}, { signal: controller.signal });
    const probeThreadId = await probe;

    Atomics.store(gates, 1, 1);
    Atomics.notify(gates, 1, Infinity);
    const heldThreadId = await heldOnA;

    assert.notEqual(probeThreadId, heldThreadId);
  } finally {
    controller.abort();
    Atomics.store(gates, 1, 1);
    Atomics.notify(gates, 1, Infinity);
    await pool.destroy();
  }
});
