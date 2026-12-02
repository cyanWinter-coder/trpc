/**
 * Sentinel returned by {@link raceWithAbort} when the abort signal wins.
 */
export const ABORTED = Symbol('aborted');

/**
 * Races `promise` against `signal`.
 *
 * Unlike `Promise.race`, an abort settles with the {@link ABORTED} sentinel
 * instead of rejecting, so an async generator parked on the race can return
 * cleanly and run its `using`/`finally` cleanups (clearing timers and
 * returning its source iterators) instead of staying parked on a promise that
 * may never settle. If `signal` is already aborted, the sentinel is returned
 * immediately.
 */
export function raceWithAbort<T>(
  promise: Promise<T>,
  signal: AbortSignal | undefined,
): Promise<T | typeof ABORTED> {
  if (!signal) {
    return promise;
  }
  if (signal.aborted) {
    return Promise.resolve(ABORTED);
  }

  return new Promise<T | typeof ABORTED>((resolve, reject) => {
    const onAbort = () => {
      cleanup();
      resolve(ABORTED);
    };
    const cleanup = () => {
      signal.removeEventListener('abort', onAbort);
    };

    signal.addEventListener('abort', onAbort, { once: true });
    promise.then(
      (value) => {
        cleanup();
        resolve(value);
      },
      (cause) => {
        cleanup();
        reject(cause);
      },
    );
  });
}

/**
 * Wraps a producer's output stream so cancelling the returned stream (the
 * response body going away) aborts `controller` and cancels the underlying
 * pipeline. The abort signal releases timer/race waits inside the generator
 * immediately; the underlying reader cancel propagates `.return()` through
 * the pipe chain. Ordinary completion never aborts.
 */
export function wrapStreamCancel<T extends Uint8Array>(
  stream: ReadableStream<T>,
  controller: AbortController,
): ReadableStream<T> {
  const reader = stream.getReader();

  return new ReadableStream<T>({
    async pull(enqueuer) {
      const chunk = await reader.read();
      if (chunk.done) {
        enqueuer.close();
      } else {
        enqueuer.enqueue(chunk.value);
      }
    },
    cancel(reason) {
      controller.abort();
      return reader.cancel(reason);
    },
  });
}
