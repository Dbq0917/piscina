import { performance } from 'node:perf_hooks';
import { AsyncResource } from 'node:async_hooks';
import { types } from 'node:util';

import type { WorkerInfo } from '../worker_pool';
import type { Task, TaskQueue, PiscinaTask } from './common';

import { onabort } from '../abort';
import { isMovable } from '../common';
import { kTransferable, kValue, kQueueOptions } from '../symbols';


export { ArrayTaskQueue } from './array_queue';
export { FixedQueue } from './fixed_queue';

export type TaskCallback = (err: Error, result: any) => void
export type TransferList = StructuredSerializeOptions['transfer']
export type TransferListItem = TransferList extends Array<infer T> ? T : never

type TaskInfoParameters = {
  task : any;
  transferList : TransferList;
  filename : string;
  name : string;
  abortSignal : AbortSignal | null;
  triggerAsyncId : number;
  autoTransferThreshold : number;
}

/**
 * Verifies if a given TaskQueue is valid
 *
 * @export
 * @param {*} value
 * @return {*}  {boolean}
 */
export function isTaskQueue (value: TaskQueue): boolean {
  return (
    typeof value === 'object' &&
    value !== null &&
    'size' in value &&
    typeof value.shift === 'function' &&
    typeof value.remove === 'function' &&
    typeof value.push === 'function'
  );
}


function taskIdFactory() {
  let taskIdCounter = 0;
  const maxint = 2147483647;
  return () => {
    taskIdCounter = (taskIdCounter + 1) & maxint;
    return taskIdCounter.toString(36);
  }
}

function isDetachableArrayBuffer (value : unknown) : value is ArrayBuffer {
  return types.isAnyArrayBuffer(value) &&
    !types.isSharedArrayBuffer(value) &&
    (value as ArrayBuffer & { detached?: boolean }).detached !== true;
}

const transferredBufferCache = new WeakMap<ArrayBuffer, ArrayBuffer>();

function findTransferredBufferViews (
  value : any,
  transferBuffers : Set<ArrayBuffer>,
  seen : Set<object>
) : boolean {
  if (value == null || typeof value !== 'object' || seen.has(value)) {
    return false;
  }

  seen.add(value);

  if (types.isArrayBufferView(value)) {
    return transferBuffers.has(value.buffer as ArrayBuffer);
  }

  if (types.isAnyArrayBuffer(value)) {
    return false;
  }

  if (value instanceof Map) {
    for (const [key, entry] of value) {
      if (findTransferredBufferViews(key, transferBuffers, seen) ||
          findTransferredBufferViews(entry, transferBuffers, seen)) {
        return true;
      }
    }
    return false;
  }

  if (value instanceof Set) {
    for (const entry of value) {
      if (findTransferredBufferViews(entry, transferBuffers, seen)) {
        return true;
      }
    }
    return false;
  }

  try {
    for (const key of Object.keys(value)) {
      if (findTransferredBufferViews(value[key], transferBuffers, seen)) {
        return true;
      }
    }
  } catch {
    return false;
  }

  return false;
}

function collectArrayBuffers (
  value : any,
  minimumByteLength : number,
  seen : Set<object>,
  buffers : Set<ArrayBuffer>
) : void {
  if (value == null || typeof value !== 'object' || seen.has(value)) {
    return;
  }

  seen.add(value);

  if (types.isArrayBufferView(value)) {
    const buffer = value.buffer;
    if (isDetachableArrayBuffer(buffer) &&
        buffer.byteLength >= minimumByteLength) {
      buffers.add(buffer);
    }
    return;
  }

  if (types.isAnyArrayBuffer(value)) {
    if (isDetachableArrayBuffer(value) &&
        value.byteLength >= minimumByteLength) {
      buffers.add(value);
    }
    return;
  }

  if (value instanceof Map) {
    for (const [key, entry] of value) {
      collectArrayBuffers(key, minimumByteLength, seen, buffers);
      collectArrayBuffers(entry, minimumByteLength, seen, buffers);
    }
    return;
  }

  if (value instanceof Set) {
    for (const entry of value) {
      collectArrayBuffers(entry, minimumByteLength, seen, buffers);
    }
    return;
  }

  try {
    for (const key of Object.keys(value)) {
      collectArrayBuffers(value[key], minimumByteLength, seen, buffers);
    }
  } catch {
    return;
  }
}

function hasDetachedBuffer (
  value : any,
  seen : Set<object>
) : boolean {
  if (value == null || typeof value !== 'object' || seen.has(value)) {
    return false;
  }

  seen.add(value);

  if (types.isArrayBufferView(value)) {
    return types.isAnyArrayBuffer(value.buffer) &&
      !types.isSharedArrayBuffer(value.buffer) &&
      ((value.buffer as ArrayBuffer & { detached?: boolean }).detached === true ||
       value.buffer.byteLength === 0);
  }

  if (types.isAnyArrayBuffer(value)) {
    return !types.isSharedArrayBuffer(value) &&
      ((value as ArrayBuffer & { detached?: boolean }).detached === true ||
       value.byteLength === 0);
  }

  if (value instanceof Map) {
    for (const [key, entry] of value) {
      if (hasDetachedBuffer(key, seen) || hasDetachedBuffer(entry, seen)) {
        return true;
      }
    }
    return false;
  }

  if (value instanceof Set) {
    for (const entry of value) {
      if (hasDetachedBuffer(entry, seen)) {
        return true;
      }
    }
    return false;
  }

  try {
    for (const key of Object.keys(value)) {
      if (hasDetachedBuffer(value[key], seen)) {
        return true;
      }
    }
  } catch {
    return false;
  }

  return false;
}

function reviveDetachedBuffers (
  task : any,
  transferList : TransferList
) : { task : any, transferList : TransferList } | null {
  if (!hasDetachedBuffer(task, new Set())) {
    return null;
  }

  const copiedBuffers = new Set<ArrayBuffer>();
  const seen = new Map<object, any>();

  const copy = (value : any) : any => {
    if (value == null || typeof value !== 'object') {
      return value;
    }

    if (types.isArrayBufferView(value)) {
      const buffer = value.buffer;
      if (types.isAnyArrayBuffer(buffer) &&
          !types.isSharedArrayBuffer(buffer) &&
          (buffer.byteLength === 0 ||
           (buffer as ArrayBuffer & { detached?: boolean }).detached === true)) {
        const cached = transferredBufferCache.get(buffer as ArrayBuffer);
        if (cached == null) return value;
        const replacementBuffer = structuredClone(cached);
        copiedBuffers.add(replacementBuffer);
        if (value instanceof DataView) {
          return new DataView(
            replacementBuffer,
            value.byteOffset,
            value.byteLength
          );
        }
        const Constructor = value.constructor as any;
        const bytesPerElement = (value as any).BYTES_PER_ELEMENT ?? 1;
        return new Constructor(
          replacementBuffer,
          value.byteOffset,
          value.byteLength / bytesPerElement
        );
      }
      return value;
    }

    if (types.isAnyArrayBuffer(value)) {
      if (types.isSharedArrayBuffer(value)) return value;
      if (value.byteLength !== 0 &&
          (value as ArrayBuffer & { detached?: boolean }).detached !== true) {
        return value;
      }
      const cached = transferredBufferCache.get(value as ArrayBuffer);
      if (cached == null) return value;
      const replacement = structuredClone(cached);
      copiedBuffers.add(replacement);
      return replacement;
    }

    if (seen.has(value)) {
      return seen.get(value);
    }

    if (value instanceof Map) {
      const result = new Map();
      seen.set(value, result);
      for (const [key, entry] of value) {
        result.set(copy(key), copy(entry));
      }
      return result;
    }

    if (value instanceof Set) {
      const result = new Set();
      seen.set(value, result);
      for (const entry of value) {
        result.add(copy(entry));
      }
      return result;
    }

    if (Array.isArray(value)) {
      const result : any[] = [];
      seen.set(value, result);
      for (const entry of value) {
        result.push(copy(entry));
      }
      return result;
    }

    const prototype = Object.getPrototypeOf(value);
    if (prototype !== Object.prototype && prototype !== null) {
      return value;
    }

    const result = Object.create(prototype);
    seen.set(value, result);
    for (const key of Object.keys(value)) {
      result[key] = copy(value[key]);
    }
    return result;
  };

  const revivedTask = copy(task);
  const transferItems = new Set<any>(transferList ?? []);
  for (const buffer of copiedBuffers) {
    transferItems.add(buffer);
  }
  for (const item of transferItems) {
    if (isDetachableArrayBuffer(item) &&
        (item.byteLength === 0 ||
         (item as ArrayBuffer & { detached?: boolean }).detached === true)) {
      transferItems.delete(item);
    }
  }

  return {
    task: revivedTask,
    transferList: [...transferItems] as TransferList
  };
}

function cacheReusableBuffers (
  task : any,
  transferList : TransferList,
  maximumByteLength : number
) : void {
  if (transferList == null || maximumByteLength <= 0) return;

  const transferBuffers = new Set<ArrayBuffer>();
  for (const item of transferList) {
    if (isDetachableArrayBuffer(item)) {
      transferBuffers.add(item);
    }
  }
  if (transferBuffers.size === 0) return;

  const buffers = new Set<ArrayBuffer>();
  collectArrayBuffers(task, 0, new Set(), buffers);
  for (const buffer of buffers) {
    if (transferBuffers.has(buffer) &&
        buffer.byteLength > 0 &&
        buffer.byteLength <= maximumByteLength &&
        !transferredBufferCache.has(buffer)) {
      transferredBufferCache.set(buffer, structuredClone(buffer));
    }
  }
}

function preserveViewBackedBuffers (
  task : any,
  transferList : TransferList
) : { task : any, transferList : TransferList } {
  if (transferList == null || transferList.length === 0) {
    return { task, transferList };
  }

  const transferBuffers = new Set<ArrayBuffer>();
  for (const item of transferList) {
    if (isDetachableArrayBuffer(item)) {
      transferBuffers.add(item);
    }
  }

  if (transferBuffers.size === 0 ||
      !findTransferredBufferViews(task, transferBuffers, new Set())) {
    return { task, transferList };
  }

  let copiedTask : any;
  try {
    copiedTask = structuredClone(task);
  } catch {
    return { task, transferList };
  }

  const copiedBuffers = new Set<ArrayBuffer>();
  collectArrayBuffers(copiedTask, 0, new Set(), copiedBuffers);

  return {
    task: copiedTask,
    transferList: [
      ...transferList.filter((item) => !isDetachableArrayBuffer(item)),
      ...copiedBuffers
    ]
  };
}

function addLargeBuffersToTransferList (
  task : any,
  transferList : TransferList,
  minimumByteLength : number
) : TransferList {
  const buffers = new Set<ArrayBuffer>();
  collectArrayBuffers(task, minimumByteLength, new Set(), buffers);

  if (buffers.size === 0) {
    return transferList;
  }

  const existing = new Set(transferList ?? []);
  const additions = [...buffers].filter((buffer) => !existing.has(buffer));
  return additions.length === 0
    ? transferList
    : [...(transferList ?? []), ...additions];
}

// Extend AsyncResource so that async relations between posting a task and
// receiving its result are visible to diagnostic tools.
export class TaskInfo extends AsyncResource implements Task {
    static getTaskId: () => string = taskIdFactory();
    callback : TaskCallback;
    task : any;
    transferList : TransferList;
    filename : string;
    name : string;
    taskId : string;
    abortSignal : AbortSignal | null;
    workerInfo : WorkerInfo | null = null;
    created : number;
    started : number;
    aborted = false;
    queued = false;
    donePublished = false;
    workerStartedAt : number | null = null;
    transferredByteLength : number = 0;
    _abortListener: (() => void) = () => { this.aborted = true; };
    _abortCleaner: (() => void) | null = null;

    constructor ({
      task,
      transferList,
      filename,
      name,
      abortSignal,
      triggerAsyncId,
      autoTransferThreshold,
    }: TaskInfoParameters,
    callback: TaskCallback) {
      super('Piscina.Task', { requireManualDestroy: true, triggerAsyncId });
      this.callback = callback;
      this.task = task;
      this.transferList = transferList;

      // If the task is a Transferable returned by
      // Piscina.move(), then add it to the transferList
      // automatically
      if (isMovable(task)) {
        // This condition should never be hit but typescript
        // complains if we dont do the check.
        /* c8 ignore next */
        if (this.transferList == null) {
          this.transferList = [];
        }
        this.transferList = this.transferList.concat(task[kTransferable]);
        this.task = task[kValue];
      } else {
        const revived = reviveDetachedBuffers(
          this.task,
          this.transferList
        );
        if (revived != null) {
          this.task = revived.task;
          this.transferList = revived.transferList;
        } else {
          const preserved = preserveViewBackedBuffers(
            this.task,
            this.transferList
          );
          this.task = preserved.task;
          this.transferList = preserved.transferList;
        }
        cacheReusableBuffers(
          this.task,
          this.transferList,
          autoTransferThreshold
        );
        this.transferList = addLargeBuffersToTransferList(
          this.task,
          this.transferList,
          autoTransferThreshold
        );
      }

      if (this.transferList != null) {
        for (const item of this.transferList) {
          if (isDetachableArrayBuffer(item)) {
            this.transferredByteLength += item.byteLength;
          }
        }
      }

      this.filename = filename;
      this.name = name;
      this.taskId = TaskInfo.getTaskId();
      this.abortSignal = abortSignal;
      this.created = performance.now();
      this.started = 0;
    }

    onAbort (value: (() => void)) {
      this._abortListener = () => {
        this.aborted = true;
        value();
      };
    }

    setAbortListener(signal: AbortSignal) : void {
      this._abortCleaner = onabort(signal, this._abortListener);
    }

    releaseTask () : any {
      const ret = this.task;
      this.task = null;
      return ret;
    }

    // TODO: implement - helpful for streaming chunks of data from worker to parent
    onResponse(_result: any) {}

    done (err : Error | null, result? : any) : void {
      // If an abort signal was used, remove the listener from it when
      // done to make sure we do not accidentally leak. Do it first: the
      // callback publishes piscina:task:done, and a subscriber that aborts
      // the signal must not terminate the Worker's next task.
      this._abortCleaner?.();
      this.runInAsyncScope(this.callback, null, err, result);
      this.emitDestroy(); // `TaskInfo`s are used only once.
    }

    get [kQueueOptions] () : {} | null {
      return this.task?.[kQueueOptions] ?? null;
    }

    get interface (): PiscinaTask {
      return {
        taskId: this.taskId,
        filename: this.filename,
        name: this.name,
        created: this.created,
        isAbortable: this.abortSignal !== null,
        [kQueueOptions]: this[kQueueOptions]
      };
    }
}

export { Task, TaskQueue, PiscinaTask };
