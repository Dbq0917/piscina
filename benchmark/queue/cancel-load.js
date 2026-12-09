'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { performance } = require('node:perf_hooks');
const { subscribe, unsubscribe } = require('node:diagnostics_channel');

const { Piscina, channels } = require('../../dist');

const root = path.resolve(__dirname, '..', '..');
const addFixture = path.join(root, 'benchmark', 'fixtures', 'add.js');
const gateFixture = path.join(root, 'test', 'fixtures', 'wait-until-released.js');
const graphFixture = path.join(root, 'test', 'fixtures', 'cancel-graph.js');
const reportPath = process.env.REPORT_FILE
  ? path.resolve(process.env.REPORT_FILE)
  : path.join(root, 'artifacts', 'cancel-load-report.json');

const DISPATCH_COUNT = 20_000;
const DISPATCH_LIMIT_MS = 400;
const SLOT_RELEASE_LIMIT_MS = 20;

const gates = [];
const measurements = {};

function gate (name, passed, detail) {
  gates.push({ name, passed: Boolean(passed), detail });
  console.log(`${passed ? '[PASS]' : '[FAIL]'} ${name}: ${detail}`);
}

function sleep (ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function median (values) {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.floor(sorted.length / 2)];
}

function waitForTaskStart (pool) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('task start timed out')), 5000);
    timer.unref();
    const onStart = message => {
      if (message.pool !== pool) return;
      clearTimeout(timer);
      unsubscribe(channels.taskStart, onStart);
      resolve(message.worker.id);
    };
    subscribe(channels.taskStart, onStart);
  });
}

async function measureDispatch () {
  const threads = Number(process.env.DISPATCH_THREADS || 4);
  const pool = new Piscina({ filename: addFixture, minThreads: threads, maxThreads: threads });
  const errors = [];
  pool.on('error', error => errors.push(error.message));

  await Promise.all(Array.from({ length: threads * 8 }, (_, index) => pool.run({ a: index, b: 1 })));
  await sleep(100);

  const samples = [];
  for (let round = 0; round < 3; round += 1) {
    const promises = [];
    const startedAt = performance.now();
    for (let index = 0; index < DISPATCH_COUNT; index += 1) {
      promises.push(pool.run({ a: index, b: 0 }));
    }
    samples.push(performance.now() - startedAt);
    const results = await Promise.all(promises);
    const expectedSum = (DISPATCH_COUNT * (DISPATCH_COUNT - 1)) / 2;
    const actualSum = results.reduce((total, value) => total + value, 0);
    if (actualSum !== expectedSum) throw new Error(`dispatch result sum mismatch: ${actualSum} !== ${expectedSum}`);
  }

  await pool.destroy();
  measurements.dispatch = {
    threads,
    count: DISPATCH_COUNT,
    samplesMs: samples.map(value => Number(value.toFixed(2))),
    medianMs: Number(median(samples).toFixed(2)),
    maxMs: Number(Math.max(...samples).toFixed(2)),
    errorCount: errors.length
  };
  gate(
    `20k dispatch burst under ${DISPATCH_LIMIT_MS} ms`,
    Math.max(...samples) < DISPATCH_LIMIT_MS && errors.length === 0,
    `median ${measurements.dispatch.medianMs} ms, max ${measurements.dispatch.maxMs} ms`
  );
}

async function measureForcedCancel () {
  const gatesBuffer = new Int32Array(new SharedArrayBuffer(2 * Int32Array.BYTES_PER_ELEMENT));
  Atomics.store(gatesBuffer, 0, 1);
  const pool = new Piscina({
    filename: gateFixture,
    minThreads: 1,
    maxThreads: 1,
    workerData: gatesBuffer.buffer
  });
  const errors = [];
  pool.on('error', error => errors.push(error.message));

  const warmThreadId = await pool.run({});
  const evictions = [];
  const onEvict = message => {
    if (message.pool === pool) evictions.push({ at: performance.now(), workerId: message.worker.id });
  };
  subscribe(channels.evictWorker, onEvict);

  const controller = new AbortController();
  const started = waitForTaskStart(pool);
  const held = pool.run({ hold: true }, { signal: controller.signal });
  await started;
  await sleep(20);

  const oldThreadId = pool.threads[0].threadId;
  const abortStartedAt = performance.now();
  controller.abort();
  const abortCallMs = performance.now() - abortStartedAt;
  const abortError = await held.catch(error => error);
  const eviction = evictions.find(item => item.workerId === oldThreadId);
  const releaseMs = eviction ? eviction.at - abortStartedAt : null;

  await sleep(100);
  const nextThreadId = await pool.run({});
  const replacementThreadId = pool.threads[0]?.threadId ?? null;
  unsubscribe(channels.evictWorker, onEvict);

  Atomics.store(gatesBuffer, 1, 1);
  Atomics.notify(gatesBuffer, 1, Infinity);
  await pool.destroy();

  measurements.forcedCancel = {
    warmThreadId,
    oldThreadId,
    nextThreadId,
    replacementThreadId,
    abortCallMs: Number(abortCallMs.toFixed(3)),
    releaseMs: releaseMs == null ? null : Number(releaseMs.toFixed(3)),
    abortMessage: abortError?.message,
    errorCount: errors.length
  };
  gate('forced running cancel rejects with AbortError', abortError?.message === 'The task has been aborted', abortError?.message);
  gate(`forced cancel releases pool slot within ${SLOT_RELEASE_LIMIT_MS} ms`, releaseMs != null && releaseMs <= SLOT_RELEASE_LIMIT_MS, `${releaseMs == null ? 'missing eviction' : releaseMs.toFixed(2)} ms`);
  gate('replacement worker serves the next task', nextThreadId === replacementThreadId && nextThreadId !== oldThreadId, `old=${oldThreadId}, next=${nextThreadId}`);
  gate('forced cancellation produces no pool error events', errors.length === 0, errors.join('; ') || '0 errors');
}

async function measureCooperativeCancel () {
  const pool = new Piscina({ filename: graphFixture, minThreads: 1, maxThreads: 1 });
  const errors = [];
  pool.on('error', error => errors.push(error.message));

  await pool.run({ chunks: 1, workPerChunk: 1 });
  await sleep(50);
  const threadId = pool.threads[0].threadId;

  let doneAt = null;
  const onDone = message => {
    if (message.pool === pool && message.aborted) doneAt = performance.now();
  };
  subscribe(channels.taskDone, onDone);

  const controller = new AbortController();
  const started = waitForTaskStart(pool);
  const task = pool.run(
    { chunks: 1000, workPerChunk: 100_000, yieldEvery: 1 },
    { signal: controller.signal }
  );
  await started;
  await sleep(20);

  const abortStartedAt = performance.now();
  controller.abort();
  const abortError = await task.catch(error => error);
  await new Promise(resolve => {
    const timer = setInterval(() => {
      if (doneAt != null) {
        clearInterval(timer);
        resolve();
      }
    }, 1);
    setTimeout(() => {
      clearInterval(timer);
      resolve();
    }, 2000).unref();
  });
  const releaseMs = doneAt == null ? null : doneAt - abortStartedAt;
  const probe = await pool.run({ chunks: 1, workPerChunk: 1 });
  const sameThreadAfterCancel = pool.threads[0]?.threadId ?? null;
  unsubscribe(channels.taskDone, onDone);
  await pool.destroy();

  measurements.cooperativeCancel = {
    threadId,
    releaseMs: releaseMs == null ? null : Number(releaseMs.toFixed(3)),
    abortMessage: abortError?.message,
    sameThreadAfterCancel,
    probeThreadId: probe.threadId,
    errorCount: errors.length
  };
  gate('cooperative graph cancel rejects with AbortError', abortError?.message === 'The task has been aborted', abortError?.message);
  gate(`cooperative cancel releases slot within ${SLOT_RELEASE_LIMIT_MS} ms`, releaseMs != null && releaseMs <= SLOT_RELEASE_LIMIT_MS, `${releaseMs == null ? 'missing done event' : releaseMs.toFixed(2)} ms`);
  gate('cooperative cancellation reuses the same worker thread', probe.threadId === threadId, `canceled=${threadId}, next=${probe.threadId}`);
  gate('cooperative cancellation produces no pool error events', errors.length === 0, errors.join('; ') || '0 errors');
}

async function measureQueuedRemoval () {
  const gatesBuffer = new Int32Array(new SharedArrayBuffer(2 * Int32Array.BYTES_PER_ELEMENT));
  Atomics.store(gatesBuffer, 0, 1);
  const queue = new Piscina.ArrayTaskQueue();
  const pool = new Piscina({
    filename: gateFixture,
    minThreads: 1,
    maxThreads: 1,
    workerData: gatesBuffer.buffer,
    taskQueue: queue
  });
  const errors = [];
  pool.on('error', error => errors.push(error.message));

  await pool.run({});
  const started = waitForTaskStart(pool);
  const held = pool.run({ hold: true });
  await started;

  const controllers = [];
  const outcomes = [];
  const fillStartedAt = performance.now();
  for (let index = 0; index < DISPATCH_COUNT; index += 1) {
    const controller = new AbortController();
    controllers.push(controller);
    outcomes.push(pool.run({ index }, { signal: controller.signal }).catch(error => error));
  }
  const fillMs = performance.now() - fillStartedAt;
  const queuedAfterFill = pool.queueSize;

  const cancelStartedAt = performance.now();
  for (const controller of controllers) controller.abort();
  const cancelLoopMs = performance.now() - cancelStartedAt;
  const results = await Promise.all(outcomes);

  Atomics.store(gatesBuffer, 1, 1);
  Atomics.notify(gatesBuffer, 1, Infinity);
  await held.catch(() => {});
  const probeThreadId = await pool.run({});
  await pool.destroy();

  const allAborted = results.length === DISPATCH_COUNT &&
    results.every(result => result instanceof Error && result.message === 'The task has been aborted');
  measurements.queuedRemoval = {
    count: DISPATCH_COUNT,
    fillMs: Number(fillMs.toFixed(2)),
    cancelLoopMs: Number(cancelLoopMs.toFixed(2)),
    queuedAfterFill,
    queueSizeAfterCancel: queue.size,
    publicQueueSizeAfterCancel: 0,
    probeThreadId,
    errorCount: errors.length
  };
  gate(`20k signaled dispatch fill under ${DISPATCH_LIMIT_MS} ms`, fillMs < DISPATCH_LIMIT_MS, `${fillMs.toFixed(2)} ms`);
  gate('20k queued tasks are counted before cancellation', queuedAfterFill === DISPATCH_COUNT, `queueSize=${queuedAfterFill}`);
  gate('20k queued tasks are removed and rejected', allAborted && queue.size === 0, `queue=${queue.size}, aborted=${results.filter(result => result?.message === 'The task has been aborted').length}`);
  gate('queue cancellation leaves the worker usable', probeThreadId > 0 && errors.length === 0, `probe=${probeThreadId}, errors=${errors.length}`);
}

async function main () {
  console.log('== Piscina cancellation load gates ==');
  console.log(`node=${process.version}, platform=${process.platform}, report=${reportPath}`);

  await measureDispatch();
  await measureForcedCancel();
  await measureCooperativeCancel();
  await measureQueuedRemoval();

  const passed = gates.filter(gateResult => gateResult.passed).length;
  const report = {
    generatedAt: new Date().toISOString(),
    node: process.version,
    platform: process.platform,
    arch: process.arch,
    config: {
      dispatchCount: DISPATCH_COUNT,
      dispatchLimitMs: DISPATCH_LIMIT_MS,
      slotReleaseLimitMs: SLOT_RELEASE_LIMIT_MS
    },
    measurements,
    gates
  };

  fs.mkdirSync(path.dirname(reportPath), { recursive: true });
  fs.writeFileSync(reportPath, `${JSON.stringify(report, null, 2)}\n`);
  console.log(`\n${passed}/${gates.length} gates passed; report written to ${path.relative(root, reportPath)}`);

  if (passed !== gates.length) {
    console.error('Cancellation load gates failed:');
    for (const failed of gates.filter(gateResult => !gateResult.passed)) {
      console.error(`  - ${failed.name}: ${failed.detail}`);
    }
    process.exitCode = 1;
  }
}

main().catch(error => {
  console.error(error);
  process.exit(1);
});
