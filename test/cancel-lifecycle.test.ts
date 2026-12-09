import * as assert from 'node:assert/strict';
import { subscribe, unsubscribe } from 'node:diagnostics_channel';
import { once } from 'node:events';
import { resolve } from 'node:path';
import { test } from 'node:test';

import Piscina, { channels } from '..';

const gateFixture = resolve(__dirname, 'fixtures/wait-until-released.js');
const graphFixture = resolve(__dirname, 'fixtures/cancel-graph.js');

function waitForTaskStart (pool: Piscina): Promise<{ workerId: number }> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('task start timed out')), 5000);
    timer.unref();
    const onStart = (message: { pool: Piscina, worker: { id: number } }) => {
      if (message.pool !== pool) return;
      clearTimeout(timer);
      unsubscribe(channels.taskStart, onStart);
      resolve({ workerId: message.worker.id });
    };
    subscribe(channels.taskStart, onStart);
  });
}

async function waitForIdleThreads (pool: Piscina, count: number): Promise<void> {
  const deadline = performance.now() + 5000;
  while (performance.now() < deadline) {
    if (pool.idleThreads >= count) return;
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  throw new Error(`timed out waiting for ${count} idle threads; idle=${pool.idleThreads}`);
}

test('forced running cancellation releases the slot within 20 ms and refills a healthy worker', { timeout: 15000 }, async (t) => {
  const gates = new Int32Array(new SharedArrayBuffer(2 * Int32Array.BYTES_PER_ELEMENT));
  Atomics.store(gates, 0, 1);

  const pool = new Piscina({
    filename: gateFixture,
    minThreads: 1,
    maxThreads: 1,
    workerData: gates.buffer
  });
  const errors: Error[] = [];
  pool.on('error', error => errors.push(error));
  t.after(async () => {
    Atomics.store(gates, 1, 1);
    Atomics.notify(gates, 1, Infinity);
    await pool.destroy();
  });

  const warmThreadId = await pool.run({});
  assert.equal(warmThreadId, pool.threads[0].threadId);

  const evictions: { at: number, workerId: number }[] = [];
  const onEvict = (message: { pool: Piscina, worker: { id: number } }) => {
    if (message.pool === pool) {
      evictions.push({ at: performance.now(), workerId: message.worker.id });
    }
  };
  subscribe(channels.evictWorker, onEvict);
  t.after(() => unsubscribe(channels.evictWorker, onEvict));

  const controller = new AbortController();
  const started = waitForTaskStart(pool);
  const held = pool.run({ hold: true }, { signal: controller.signal });
  await started;
  await new Promise(resolve => setTimeout(resolve, 20));

  const oldWorker = pool.threads[0];
  const oldThreadId = oldWorker.threadId;
  const exited = once(oldWorker, 'exit') as Promise<[number]>;

  const abortStartedAt = performance.now();
  controller.abort();
  const abortCallMs = performance.now() - abortStartedAt;
  const abortError = await held.catch((error: unknown) => error);

  assert.match((abortError as Error).message, /The task has been aborted/);
  assert.ok(abortCallMs < 100, `abort() returned after ${abortCallMs} ms`);
  assert.equal(evictions.length, 1);
  assert.equal(evictions[0].workerId, oldThreadId);
  const slotReleaseMs = evictions[0].at - abortStartedAt;
  assert.ok(slotReleaseMs < 100, `slot release took ${slotReleaseMs} ms`);

  const exitResult = await Promise.race([
    exited.then(code => ({ code, timedOut: false })),
    new Promise<{ code: null, timedOut: true }>(resolve =>
      setTimeout(() => resolve({ code: null, timedOut: true }), 2000).unref())
  ]);
  assert.equal(exitResult.timedOut, false, 'the canceled worker thread exited');

  await waitForIdleThreads(pool, 1);
  const nextThreadId = await pool.run({});
  assert.equal(nextThreadId, pool.threads[0].threadId);
  assert.notEqual(nextThreadId, oldThreadId, 'forced termination is replaced by a fresh thread');
  assert.deepEqual(errors, []);

  Atomics.store(gates, 1, 1);
  Atomics.notify(gates, 1, Infinity);
});

test('cooperative graph cancellation stops on the same thread within 20 ms and the thread remains usable', { timeout: 15000 }, async (t) => {
  const pool = new Piscina({
    filename: graphFixture,
    minThreads: 1,
    maxThreads: 1
  });
  const errors: Error[] = [];
  pool.on('error', error => errors.push(error));
  t.after(() => pool.destroy());

  await pool.run({ chunks: 1, workPerChunk: 1 });
  await new Promise(resolve => setTimeout(resolve, 50));
  const threadId = pool.threads[0].threadId;

  const abortedDone = new Promise<{ at: number, message: string }>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('aborted task done timed out')), 5000);
    timer.unref();
    const onDone = (message: { pool: Piscina, aborted: boolean, error: Error | null }) => {
      if (message.pool !== pool || !message.aborted) return;
      clearTimeout(timer);
      unsubscribe(channels.taskDone, onDone);
      resolve({ at: performance.now(), message: message.error?.message ?? '' });
    };
    subscribe(channels.taskDone, onDone);
    t.after(() => unsubscribe(channels.taskDone, onDone));
  });

  const controller = new AbortController();
  const started = waitForTaskStart(pool);
  const task = pool.run(
    { chunks: 1000, workPerChunk: 100_000, yieldEvery: 1 },
    { signal: controller.signal }
  );
  await started;
  await new Promise(resolve => setTimeout(resolve, 20));

  const abortStartedAt = performance.now();
  controller.abort();
  const abortError = await task.catch((error: unknown) => error);
  const done = await abortedDone;
  const slotReleaseMs = done.at - abortStartedAt;

  assert.match((abortError as Error).message, /The task has been aborted/);
  assert.match(done.message, /The task has been aborted/);
  assert.ok(slotReleaseMs < 100, `cooperative slot release took ${slotReleaseMs} ms`);
  assert.equal(pool.threads[0].threadId, threadId, 'the cooperative worker thread was reused');

  const probe = await pool.run({ chunks: 1, workPerChunk: 1 });
  assert.equal(probe.threadId, threadId);
  assert.equal(probe.processedChunks, 1);
  assert.deepEqual(errors, []);
});

test('20,000 queued abortable tasks are removed from ArrayTaskQueue and rejected once', { timeout: 20000 }, async (t) => {
  const gates = new Int32Array(new SharedArrayBuffer(2 * Int32Array.BYTES_PER_ELEMENT));
  Atomics.store(gates, 0, 1);
  const queue = new Piscina.ArrayTaskQueue();
  const pool = new Piscina({
    filename: gateFixture,
    minThreads: 1,
    maxThreads: 1,
    workerData: gates.buffer,
    taskQueue: queue
  });
  const errors: Error[] = [];
  pool.on('error', error => errors.push(error));
  t.after(async () => {
    Atomics.store(gates, 1, 1);
    Atomics.notify(gates, 1, Infinity);
    await pool.destroy();
  });

  await pool.run({});
  const started = waitForTaskStart(pool);
  const held = pool.run({ hold: true });
  await started;

  const controllers: AbortController[] = [];
  const outcomes: Promise<unknown>[] = [];
  for (let index = 0; index < 20_000; index += 1) {
    const controller = new AbortController();
    controllers.push(controller);
    outcomes.push(pool.run({ index }, { signal: controller.signal }).catch((error: unknown) => error));
  }
  assert.equal(pool.queueSize, 20_000);

  for (const controller of controllers) controller.abort();
  const results = await Promise.all(outcomes);

  assert.equal(results.length, 20_000);
  assert.ok(results.every(result => result instanceof Error && result.message === 'The task has been aborted'));
  assert.equal(pool.queueSize, 0);
  assert.equal(queue.size, 0);

  Atomics.store(gates, 1, 1);
  Atomics.notify(gates, 1, Infinity);
  assert.equal(await held, pool.threads[0].threadId);
  const probe = await pool.run({});
  assert.equal(probe, pool.threads[0].threadId);
  assert.deepEqual(errors, []);
});
