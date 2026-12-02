import { Unpromise } from '../../../vendor/unpromise';
import { iteratorResource } from './asyncIterable';
import { ABORTED } from './cancellation';
import { disposablePromiseTimerResult, timerResource } from './timerResource';

export const PING_SYM = Symbol('ping');

/**
 * Derives a new {@link AsyncGenerator} based of {@link iterable}, that yields {@link PING_SYM}
 * whenever no value has been yielded for {@link pingIntervalMs}.
 *
 * When `signal` aborts (e.g. the response was cancelled because the client
 * disconnected), the wait settles with {@link ABORTED} and the generator
 * returns, disposing the pending ping timer and the source iterator instead
 * of leaving them alive until the next ping interval.
 */
export async function* withPing<TValue>(
  iterable: AsyncIterable<TValue>,
  pingIntervalMs: number,
  signal?: AbortSignal,
): AsyncGenerator<TValue | typeof PING_SYM> {
  await using iterator = iteratorResource(iterable);

  // declaration outside the loop for garbage collection reasons
  let result:
    | null
    | IteratorResult<TValue>
    | typeof disposablePromiseTimerResult
    | typeof ABORTED;

  let nextPromise = iterator.next();

  while (true) {
    using pingPromise = timerResource(pingIntervalMs);

    const raceInputs: Array<
      Promise<
        | IteratorResult<TValue>
        | typeof disposablePromiseTimerResult
        | typeof ABORTED
      >
    > = [nextPromise, pingPromise.start()];

    let onAbort: (() => void) | undefined;
    if (signal) {
      if (signal.aborted) {
        return;
      }
      // Resolves only when the signal aborts; the listener is removed as
      // soon as the race settles so a long-lived signal doesn't accumulate
      // listeners across iterations.
      const abortPromise = new Promise<typeof ABORTED>((resolve) => {
        onAbort = () => resolve(ABORTED);
        signal.addEventListener('abort', onAbort, { once: true });
      });
      raceInputs.push(abortPromise);
    }

    let raced: Awaited<(typeof raceInputs)[number]>;
    try {
      raced = await Unpromise.race(raceInputs);
    } finally {
      if (onAbort) {
        signal?.removeEventListener('abort', onAbort);
      }
    }

    if (raced === ABORTED) {
      return;
    }

    result = raced;

    if (result === disposablePromiseTimerResult) {
      // cancelled
      yield PING_SYM;
      continue;
    }

    if (result.done) {
      return result.value;
    }

    nextPromise = iterator.next();
    yield result.value;

    // free up reference for garbage collection
    result = null;
  }
}
