import { fileURLToPath, URL } from 'node:url';
import { availableParallelism } from 'node:os';

import { kCancellationAware, kMovable, kTransferable, kValue } from './symbols';

// States whether the worker is ready to receive tasks
export const READY = '_WORKER_READY';
export const HANDLER_READY_MESSAGE = '_PISCINA_HANDLER_READY';
export const CANCEL_TASK_MESSAGE = '_PISCINA_CANCEL_TASK';

/**
 * True if the object implements the Transferable interface
 *
 * @export
 * @param {unknown} value
 * @return {*}  {boolean}
 */
export function isTransferable (value: unknown): boolean {
  return (
    value != null &&
    typeof value === 'object' &&
    kTransferable in value &&
    kValue in value
  );
}

/**
 * True if object implements Transferable and has been returned
 * by the Piscina.move() function
 *
 * TODO: narrow down the type of value
 * @export
 * @param {(unknown & PiscinaMovable)} value
 * @return {*}  {boolean}
 */
export function isMovable (value: any): boolean {
  return isTransferable(value) && value[kMovable] === true;
}

export function markMovable (value: {}): void {
  Object.defineProperty(value, kMovable, {
    enumerable: false,
    configurable: true,
    writable: true,
    value: true
  });
}

// State of Piscina pool
export const commonState = {
  isWorkerThread: false,
  workerData: undefined
};

export function maybeFileURLToPath (filename : string) : string {
  return filename.startsWith('file:')
    ? fileURLToPath(new URL(filename))
    : filename;
}

export function getAvailableParallelism () : number {
  return availableParallelism();
}

export function isCancellationAwareHandler (handler: unknown): boolean {
  if (typeof handler !== 'function') {
    return false;
  }
  return handler.length >= 2 ||
    (handler as { [kCancellationAware]?: boolean })[kCancellationAware] === true;
}

// Copy own properties onto a prototype-less object, so that options are never
// resolved through a polluted prototype chain.
export function withNullPrototype<T extends object>(source: T, overrides?: Partial<T>): T {
  return Object.assign(Object.create(null), source, overrides)
}
