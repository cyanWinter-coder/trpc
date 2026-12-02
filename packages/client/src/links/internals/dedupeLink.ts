/* istanbul ignore file -- @preserve */
// We're not actually exporting this link
import type { Observable, Unsubscribable } from '@trpc/server/observable';
import { observable, share } from '@trpc/server/observable';
import type { AnyRouter } from '@trpc/server/unstable-core-do-not-import';
import type { Operation, TRPCLink } from '../types';

type CallSignal = Operation['signal'];

/**
 * Whether two calls carry the same request-affecting data. The path is
 * compared by the caller; input and context compare by content, so object
 * key order and cycles do not matter. Functions, class instances and other
 * non-data values compare by reference: a wrong "no" only costs one extra
 * request, a wrong "yes" would hand a caller another call's result.
 */
function isSameCall(a: Operation, b: Operation): boolean {
  return (
    a.path === b.path &&
    deepEqual(a.input, b.input) &&
    deepEqual(a.context, b.context)
  );
}

const isPlainObjectProto = (proto: unknown) =>
  proto === Object.prototype || proto === null;

function sameBytes(a: ArrayBufferView, b: ArrayBufferView): boolean {
  if (a.byteLength !== b.byteLength) {
    return false;
  }
  const x = new Uint8Array(a.buffer, a.byteOffset, a.byteLength);
  const y = new Uint8Array(b.buffer, b.byteOffset, b.byteLength);
  return x.every((byte, index) => byte === y[index]);
}

/**
 * Deep equality for dedupe keys: plain objects (any key order), arrays,
 * `Map`s, `Set`s, `Date`s, `URL`s, `URLSearchParams`, `Headers`, `RegExp`s
 * and typed arrays compare by content. Everything else compares by
 * reference. Cycles compare equal once both sides loop back to a pair.
 */
function deepEqual(
  a: unknown,
  b: unknown,
  seen: Map<object, Set<object>> = new Map<object, Set<object>>(),
): boolean {
  if (Object.is(a, b)) {
    return true;
  }
  if (
    typeof a !== 'object' ||
    typeof b !== 'object' ||
    a === null ||
    b === null
  ) {
    return false;
  }
  const proto = Object.getPrototypeOf(a);
  if (proto !== Object.getPrototypeOf(b)) {
    return false;
  }

  let pairs = seen.get(a);
  if (pairs?.has(b)) {
    return true;
  }
  if (!pairs) {
    seen.set(a, (pairs = new Set()));
  }
  pairs.add(b);

  if (a instanceof Date) {
    return Object.is(a.getTime(), (b as Date).getTime());
  }
  if (a instanceof URL) {
    return a.href === (b as URL).href;
  }
  if (a instanceof URLSearchParams) {
    return a.toString() === (b as URLSearchParams).toString();
  }
  if (a instanceof RegExp) {
    return a.source === (b as RegExp).source && a.flags === (b as RegExp).flags;
  }
  if (a instanceof Headers) {
    return deepEqual([...a], [...(b as Headers)], seen);
  }
  if (ArrayBuffer.isView(a)) {
    return sameBytes(a, b as ArrayBufferView);
  }
  if (a instanceof ArrayBuffer) {
    return sameBytes(new Uint8Array(a), new Uint8Array(b as ArrayBuffer));
  }
  if (a instanceof Map) {
    const other = b as Map<unknown, unknown>;
    if (a.size !== other.size) {
      return false;
    }
    for (const [key, value] of a) {
      if (!other.has(key) || !deepEqual(value, other.get(key), seen)) {
        return false;
      }
    }
    return true;
  }
  if (a instanceof Set) {
    const other = b as Set<unknown>;
    if (a.size !== other.size) {
      return false;
    }
    for (const value of a) {
      if (!other.has(value)) {
        return false;
      }
    }
    return true;
  }
  if (Array.isArray(a)) {
    const other = b as unknown[];
    if (a.length !== other.length) {
      return false;
    }
    for (let index = 0; index < a.length; index++) {
      if (
        index in a !== index in other ||
        !deepEqual(a[index], other[index], seen)
      ) {
        return false;
      }
    }
    return true;
  }
  if (!isPlainObjectProto(proto)) {
    return false;
  }
  const x = a as Record<string, unknown>;
  const y = b as Record<string, unknown>;
  const keys = Object.keys(x);
  if (keys.length !== Object.keys(y).length) {
    return false;
  }
  return keys.every(
    (key) =>
      Object.prototype.hasOwnProperty.call(y, key) &&
      deepEqual(x[key], y[key], seen),
  );
}

interface JoinableEntry {
  /** Whether `op` is the same call (path, input and context) as the opener. */
  matches: (op: Operation) => boolean;
  /** The one shared execution every joined caller reads. */
  shared$: Observable<any, any>;
}

/**
 * One caller's view of a shared execution. Subscribing attaches the caller
 * to the multicast; unsubscribing or aborting the caller's own signal ends
 * only this view. The shared run is driven by its own signal and stays
 * alive while any other caller is still reading.
 */
function callerView(
  shared$: Observable<any, any>,
  signal: CallSignal,
): Observable<any, any> {
  return observable((observer) => {
    let detached = false;
    let subscription: Unsubscribable | null = null;

    const detach = () => {
      detached = true;
      signal?.removeEventListener('abort', onAbort);
      subscription?.unsubscribe();
    };

    const onAbort = () => {
      if (detached) {
        return;
      }
      detach();
      // Fail only this caller, with the signal's reason, like a link that
      // forwards `op.signal` to the request would.
      observer.error(signal?.reason ?? new Error('The operation was aborted'));
    };

    signal?.addEventListener('abort', onAbort, { once: true });

    subscription = shared$.subscribe({
      next(value) {
        if (!detached) {
          observer.next(value);
        }
      },
      error(error) {
        if (detached) {
          return;
        }
        detached = true;
        signal?.removeEventListener('abort', onAbort);
        observer.error(error);
      },
      complete() {
        if (detached) {
          return;
        }
        detached = true;
        signal?.removeEventListener('abort', onAbort);
        observer.complete();
      },
    });

    return () => {
      detach();
    };
  });
}

/**
 * A call whose signal is already aborted fails on the next microtask without
 * touching a shared run, matching a terminating link that checks the signal
 * before sending the request.
 */
function abortedCallObservable(
  signal: NonNullable<CallSignal>,
): Observable<any, any> {
  return observable((observer) => {
    queueMicrotask(() => {
      observer.error(signal.reason ?? new Error('The operation was aborted'));
    });
  });
}

/**
 * Joins identical in-flight queries into one execution. The join key covers
 * the path, the deeply compared input and the whole per-call context, so
 * calls whose context changes the request (headers, flags, a per-call
 * `retry`, ...) are never merged. Every waiter shares the one execution
 * (including any retries downstream of this link), but each waiter can
 * leave or abort independently: one caller's cancellation never stops the
 * shared run for the others. Mutations pass through untouched.
 *
 * @internal used for testing
 */
export function dedupeLink<
  TRouter extends AnyRouter = AnyRouter,
>(): TRPCLink<TRouter> {
  // initialized config
  return () => {
    // initialized in app: the runs that still have waiters
    const entries = new Set<JoinableEntry>();

    return ({ op, next }) => {
      // initialized for request

      if (op.type !== 'query') {
        // Mutations are never deduped; subscriptions keep their own stream.
        return next(op);
      }

      if (op.signal?.aborted) {
        return abortedCallObservable(op.signal);
      }

      const existing = [...entries].find((entry) => entry.matches(op));
      if (existing) {
        return callerView(existing.shared$, op.signal);
      }

      // The shared execution carries a private signal. Caller signals are
      // only observed by their own `callerView`, so aborting one caller can
      // never abort the request the other waiters share.
      const sharedController = new AbortController();
      const sharedOp: Operation = {
        ...op,
        signal: sharedController.signal,
      };

      const shared$ = observable((observer) => {
        function removeEntry() {
          entries.delete(entry);
        }
        const subscription = next(sharedOp).subscribe({
          ...observer,
          error(error) {
            removeEntry();
            observer.error(error);
          },
          complete() {
            removeEntry();
            observer.complete();
          },
        });
        return () => {
          removeEntry();
          sharedController.abort();
          subscription.unsubscribe();
        };
      }).pipe(share());

      const entry: JoinableEntry = {
        matches(candidate) {
          return isSameCall(candidate, op);
        },
        shared$,
      };
      entries.add(entry);

      return callerView(shared$, op.signal);
    };
  };
}
