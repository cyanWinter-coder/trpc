import { getEventListeners } from 'node:events';
import { describe, expect, test, vi, afterEach } from 'vitest';
import { jsonlStreamProducer } from './jsonl';
import { sseStreamConsumer, sseStreamProducer } from './sse';
import type { EventSourceLike } from './sse.types';

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

/** Flush a number of promise/microtask hops so stream cancellation unwinds. */
async function flushMicrotasks(hops = 30) {
  for (let i = 0; i < hops; i++) {
    await Promise.resolve();
  }
}

/**
 * A controllable infinite source: yields one value, then parks on a deferred
 * that the test releases after cancellation, so generator `finally` blocks
 * can run.
 */
function parkedSource() {
  let releasePark: () => void = () => {};
  const parked = new Promise<void>((resolve) => {
    releasePark = resolve;
  });
  const cleanup = vi.fn();
  async function* source() {
    try {
      yield { value: 1 };
      await parked;
      yield { value: 2 };
    } finally {
      cleanup();
    }
  }
  return { source: source(), cleanup, releasePark };
}

describe('stream cancellation cleanup', () => {
  test('JSONL producer clears the ping timer and returns its source on cancel', async () => {
    vi.useFakeTimers();
    const { source, cleanup, releasePark } = parkedSource();

    const stream = jsonlStreamProducer({
      data: { 0: source },
      pingMs: 10,
    });
    const reader = stream.getReader();
    await reader.read(); // head line
    await flushMicrotasks();

    // The ping wait owns exactly one armed timer.
    expect(vi.getTimerCount()).toBeGreaterThan(0);

    await reader.cancel().catch(() => {});
    await flushMicrotasks();

    // Closing the response must dispose the ping timer immediately.
    expect(vi.getTimerCount()).toBe(0);

    // Let the parked source resume so its `finally` runs.
    releasePark();
    await flushMicrotasks(50);
    expect(cleanup).toHaveBeenCalledTimes(1);
  });

  test('SSE producer clears the ping timer and returns its source on cancel', async () => {
    vi.useFakeTimers();
    const { source, cleanup, releasePark } = parkedSource();

    const stream = sseStreamProducer({
      data: source,
      ping: { enabled: true, intervalMs: 10 },
    });
    const reader = stream.getReader();
    await reader.read(); // connected event
    await flushMicrotasks();

    expect(vi.getTimerCount()).toBeGreaterThan(0);

    await reader.cancel().catch(() => {});
    await flushMicrotasks();

    expect(vi.getTimerCount()).toBe(0);

    releasePark();
    await flushMicrotasks(50);
    expect(cleanup).toHaveBeenCalledTimes(1);
  });
});

class FakeEventSource {
  CONNECTING = 0;
  OPEN = 1;
  CLOSED = 2;
  readyState = 1;
  static last: FakeEventSource | null = null;
  private listeners = new Map<string, Set<(ev: any) => void>>();

  constructor(
    public url: string,
    _init?: EventSourceLike.InitDict,
  ) {
    FakeEventSource.last = this;
  }

  addEventListener(type: string, listener: (ev: any) => void) {
    const set = this.listeners.get(type) ?? new Set();
    set.add(listener);
    this.listeners.set(type, set);
  }

  removeEventListener(type: string, listener: (ev: any) => void) {
    this.listeners.get(type)?.delete(listener);
  }

  close() {
    this.readyState = this.CLOSED;
  }

  emit(type: string, event: Record<string, unknown> = {}) {
    const rawData = event['data'];
    const message = {
      data:
        typeof rawData === 'string' ? rawData : JSON.stringify(rawData ?? {}),
      lastEventId: undefined,
      ...event,
    };
    for (const listener of this.listeners.get(type) ?? []) {
      listener(message);
    }
  }
}

describe('sseStreamConsumer termination is idempotent', () => {
  test('abort, a closed error and a return event settle the iterator once', async () => {
    const abortController = new AbortController();
    const iterable = sseStreamConsumer<{
      data: unknown;
      error: unknown;
      EventSource: typeof FakeEventSource;
    }>({
      url: () => 'http://localhost/sse',
      init: () => ({}),
      signal: abortController.signal,
      EventSource: FakeEventSource as never,
    });

    const iterator = iterable[Symbol.asyncIterator]();
    const first = await iterator.next();
    expect(first.value.type).toBe('connecting');
    const eventSource = FakeEventSource.last!;

    // Every terminal trigger fires at once, out of order.
    abortController.abort();
    expect(eventSource.readyState).toBe(eventSource.CLOSED);
    expect(() =>
      eventSource.emit('error', { readyState: eventSource.CLOSED }),
    ).not.toThrow();
    expect(() => eventSource.emit('return', {})).not.toThrow();

    // The abort path closed the controller: the next read is a clean done.
    const terminal = await iterator.next();
    expect(terminal.done).toBe(true);

    // A further read after termination is still a clean done, not a throw.
    await expect(iterator.next()).resolves.toMatchObject({ done: true });

    // The signal's abort listener was released with the stream.
    expect(getEventListeners(abortController.signal, 'abort')).toHaveLength(0);
  });

  test('returning the iterator closes the EventSource and releases the listener', async () => {
    const abortController = new AbortController();
    const iterable = sseStreamConsumer<{
      data: unknown;
      error: unknown;
      EventSource: typeof FakeEventSource;
    }>({
      url: () => 'http://localhost/sse',
      init: () => ({}),
      signal: abortController.signal,
      EventSource: FakeEventSource as never,
    });

    const iterator = iterable[Symbol.asyncIterator]();
    await iterator.next(); // connecting
    const eventSource = FakeEventSource.last!;

    await expect(iterator.return!()).resolves.toMatchObject({ done: true });
    expect(eventSource.readyState).toBe(eventSource.CLOSED);
    expect(getEventListeners(abortController.signal, 'abort')).toHaveLength(0);

    // Repeated termination is a no-op rather than a rejected return.
    await expect(iterator.return!()).resolves.toMatchObject({ done: true });
    abortController.abort();
  });

  test('a closed error terminates with the event and ignores later terminals', async () => {
    const abortController = new AbortController();
    const iterable = sseStreamConsumer<{
      data: unknown;
      error: unknown;
      EventSource: typeof FakeEventSource;
    }>({
      url: () => 'http://localhost/sse',
      init: () => ({}),
      signal: abortController.signal,
      EventSource: FakeEventSource as never,
    });

    const iterator = iterable[Symbol.asyncIterator]();
    await iterator.next(); // connecting
    const eventSource = FakeEventSource.last!;

    // A fatal error has already moved the EventSource to CLOSED.
    eventSource.close();
    eventSource.emit('error', {
      readyState: eventSource.CLOSED,
      type: 'error',
      message: 'connection lost',
    });

    await expect(iterator.next()).rejects.toMatchObject({
      readyState: eventSource.CLOSED,
      message: 'connection lost',
    });

    // Later abort/return triggers must not throw or re-settle.
    expect(() => {
      abortController.abort();
      eventSource.emit('return', {});
    }).not.toThrow();
  });
});
