import { observable } from '@trpc/server/observable';
import type { AnyRouter } from '@trpc/server/unstable-core-do-not-import';
import type { OperationLink } from '../..';
import { TRPCClientError } from '../../TRPCClientError';
import { retryLink } from '../retryLink';
import { createChain } from './createChain';
import { dedupeLink } from './dedupeLink';

test('dedupeLink', async () => {
  const endingLinkTriggered = vi.fn();
  const timerTriggered = vi.fn();
  const links: OperationLink<AnyRouter, any, any>[] = [
    // "dedupe link"
    dedupeLink()(null as any),
    ({ op }) => {
      return observable((subscribe) => {
        endingLinkTriggered();
        const timer = setTimeout(() => {
          timerTriggered();
          subscribe.next({
            result: {
              type: 'data',
              data: {
                input: op.input,
              },
            },
          });
          subscribe.complete();
        }, 1);
        return () => {
          clearTimeout(timer);
        };
      });
    },
  ];
  {
    const call1 = createChain<AnyRouter, unknown, unknown>({
      links,
      op: {
        type: 'query',
        id: 1,
        input: 'world',
        path: 'hello',
        context: {},
        signal: null,
      },
    });

    const call2 = createChain<AnyRouter, unknown, unknown>({
      links,
      op: {
        type: 'query',
        id: 1,
        input: 'world',
        path: 'hello',
        context: {},
        signal: null,
      },
    });
    const next = vi.fn();
    call1.subscribe({ next });
    call2.subscribe({ next });

    expect(endingLinkTriggered).toHaveBeenCalledTimes(1);
    await vi.waitFor(() => {
      expect(timerTriggered).toHaveBeenCalledTimes(1);
    });

    expect(next).toHaveBeenCalledTimes(2);
  }
});

test('dedupe - cancel one does not cancel the other', async () => {
  const endingLinkTriggered = vi.fn();
  const timerTriggered = vi.fn();
  const links: OperationLink<AnyRouter, any, any>[] = [
    // "dedupe link"
    dedupeLink()(null as any),
    ({ op }) => {
      return observable((subscribe) => {
        endingLinkTriggered();
        const timer = setTimeout(() => {
          timerTriggered();
          subscribe.next({
            result: {
              type: 'data',
              data: {
                input: op.input,
              },
            },
          });
          subscribe.complete();
        }, 1);
        return () => {
          clearTimeout(timer);
        };
      });
    },
  ];

  {
    const call1 = createChain<AnyRouter, unknown, unknown>({
      links,
      op: {
        type: 'query',
        id: 1,
        input: 'world',
        path: 'hello',
        context: {},
        signal: null,
      },
    });

    const call2 = createChain<AnyRouter, unknown, unknown>({
      links,
      op: {
        type: 'query',
        id: 1,
        input: 'world',
        path: 'hello',
        context: {},
        signal: null,
      },
    });
    const next = vi.fn();
    const call1$ = call1.subscribe({ next });
    call2.subscribe({ next });
    call1$.unsubscribe();

    expect(endingLinkTriggered).toHaveBeenCalledTimes(1);
    await vi.waitFor(() => {
      expect(timerTriggered).toHaveBeenCalledTimes(1);

      expect(next).toHaveBeenCalledTimes(1);
    });
  }
});

function contextEchoEnding(endingCalls: (op: unknown) => void) {
  return ({ op }: { op: { context: Record<string, unknown> } }) => {
    return observable((observer) => {
      endingCalls(op);
      queueMicrotask(() => {
        observer.next({
          result: {
            type: 'data' as const,
            data: { context: op.context },
          },
        });
        observer.complete();
      });
    });
  };
}

function queryOp(overrides: {
  id: number;
  context: Record<string, unknown>;
  signal?: AbortSignal | null;
  input?: unknown;
  path?: string;
  type?: 'query' | 'mutation';
}) {
  return {
    type: 'query' as const,
    input: 'world',
    path: 'hello',
    signal: null,
    ...overrides,
  };
}

test('dedupe key includes context: calls with different context run separately', async () => {
  const endingCalls = vi.fn();
  const links: OperationLink<AnyRouter, any, any>[] = [
    dedupeLink()(null as any),
    contextEchoEnding(endingCalls) as OperationLink<AnyRouter, any, any>,
  ];

  const nextA = vi.fn();
  const nextB = vi.fn();
  createChain<AnyRouter, unknown, unknown>({
    links,
    op: queryOp({ id: 1, context: { tenant: 'a' } }),
  }).subscribe({ next: nextA });
  createChain<AnyRouter, unknown, unknown>({
    links,
    op: queryOp({ id: 2, context: { tenant: 'b' } }),
  }).subscribe({ next: nextB });

  await vi.waitFor(() => {
    expect(endingCalls).toHaveBeenCalledTimes(2);
  });
  expect(nextA.mock.calls[0]?.[0]).toMatchObject({
    result: { data: { context: { tenant: 'a' } } },
  });
  expect(nextB.mock.calls[0]?.[0]).toMatchObject({
    result: { data: { context: { tenant: 'b' } } },
  });
});

test('dedupe merges calls whose context is deeply equal regardless of key order', async () => {
  const endingCalls = vi.fn();
  const links: OperationLink<AnyRouter, any, any>[] = [
    dedupeLink()(null as any),
    contextEchoEnding(endingCalls) as OperationLink<AnyRouter, any, any>,
  ];

  const nextA = vi.fn();
  const nextB = vi.fn();
  createChain<AnyRouter, unknown, unknown>({
    links,
    op: queryOp({
      id: 1,
      context: { headers: { trace: 't1' }, flags: { a: 1, b: 2 } },
    }),
  }).subscribe({ next: nextA });
  createChain<AnyRouter, unknown, unknown>({
    links,
    op: queryOp({
      id: 2,
      context: { headers: { trace: 't1' }, flags: { b: 2, a: 1 } },
    }),
  }).subscribe({ next: nextB });

  await vi.waitFor(() => {
    expect(nextB).toHaveBeenCalledTimes(1);
  });
  expect(nextA).toHaveBeenCalledTimes(1);
  expect(endingCalls).toHaveBeenCalledTimes(1);
});

test('dedupe keeps calls apart when context carries different functions', async () => {
  const endingCalls = vi.fn();
  const links: OperationLink<AnyRouter, any, any>[] = [
    dedupeLink()(null as any),
    contextEchoEnding(endingCalls) as OperationLink<AnyRouter, any, any>,
  ];

  const retryA = () => true;
  const retryB = () => false;
  const nextA = vi.fn();
  const nextB = vi.fn();
  createChain<AnyRouter, unknown, unknown>({
    links,
    op: queryOp({ id: 1, context: { retry: retryA } }),
  }).subscribe({ next: nextA });
  createChain<AnyRouter, unknown, unknown>({
    links,
    op: queryOp({ id: 2, context: { retry: retryB } }),
  }).subscribe({ next: nextB });

  await vi.waitFor(() => {
    expect(endingCalls).toHaveBeenCalledTimes(2);
  });
  expect(nextA).toHaveBeenCalledTimes(1);
  expect(nextB).toHaveBeenCalledTimes(1);
});

test('dedupe: aborting one merged call’s signal ends only that call', async () => {
  const endingTriggered = vi.fn();
  const endingAborted = vi.fn();
  const sharedSignals: AbortSignal[] = [];
  const links: OperationLink<AnyRouter, any, any>[] = [
    dedupeLink()(null as any),
    ({ op }) => {
      return observable((observer) => {
        endingTriggered();
        sharedSignals.push(op.signal!);
        let delivered = false;
        const timer = setTimeout(() => {
          delivered = true;
          observer.next({
            result: { type: 'data', data: { ok: true } },
          });
          observer.complete();
        }, 10);
        const onAbort = () => {
          // A teardown abort after the result is delivered is normal cleanup;
          // this spy only records an abort that reaches a live request.
          if (delivered) {
            return;
          }
          endingAborted();
          clearTimeout(timer);
          observer.error(new TRPCClientError('ending aborted'));
        };
        op.signal?.addEventListener('abort', onAbort, { once: true });
        return () => {
          clearTimeout(timer);
          op.signal?.removeEventListener('abort', onAbort);
        };
      });
    },
  ];

  const caller1 = new AbortController();
  const caller2 = new AbortController();
  const next1 = vi.fn();
  const error1 = vi.fn();
  const next2 = vi.fn();
  const error2 = vi.fn();

  createChain<AnyRouter, unknown, unknown>({
    links,
    op: queryOp({ id: 1, context: {}, signal: caller1.signal }),
  }).subscribe({ next: next1, error: error1 });
  createChain<AnyRouter, unknown, unknown>({
    links,
    op: queryOp({ id: 2, context: {}, signal: caller2.signal }),
  }).subscribe({ next: next2, error: error2 });

  // The first caller cancels before the shared request resolves.
  caller1.abort();

  await vi.waitFor(() => {
    expect(next2).toHaveBeenCalledTimes(1);
  });
  expect(next1).not.toHaveBeenCalled();
  expect(error1).toHaveBeenCalledTimes(1);
  expect(error2).not.toHaveBeenCalled();
  expect(endingTriggered).toHaveBeenCalledTimes(1);
  expect(endingAborted).not.toHaveBeenCalled();
  // The shared run is driven by its own signal, not either caller's signal.
  expect(sharedSignals[0]).not.toBe(caller1.signal);
  expect(sharedSignals[0]).not.toBe(caller2.signal);

  caller2.abort();
});

test('dedupe: a call whose signal is already aborted fails without opening or joining a run', async () => {
  const endingCalls = vi.fn();
  const links: OperationLink<AnyRouter, any, any>[] = [
    dedupeLink()(null as any),
    contextEchoEnding(endingCalls) as OperationLink<AnyRouter, any, any>,
  ];

  const alreadyAborted = new AbortController();
  alreadyAborted.abort();
  const errorA = vi.fn();
  const nextB = vi.fn();
  const errorB = vi.fn();

  // The aborted call is subscribed first; it must not open the shared run.
  createChain<AnyRouter, unknown, unknown>({
    links,
    op: queryOp({ id: 1, context: {}, signal: alreadyAborted.signal }),
  }).subscribe({ error: errorA });
  createChain<AnyRouter, unknown, unknown>({
    links,
    op: queryOp({ id: 2, context: {} }),
  }).subscribe({ next: nextB, error: errorB });

  await vi.waitFor(() => {
    expect(nextB).toHaveBeenCalledTimes(1);
  });
  expect(errorA).toHaveBeenCalledTimes(1);
  expect(errorB).not.toHaveBeenCalled();
  expect(endingCalls).toHaveBeenCalledTimes(1);
});

test('dedupe does not merge mutations', () => {
  const endingCalls = vi.fn();
  const links: OperationLink<AnyRouter, any, any>[] = [
    dedupeLink()(null as any),
    ({ op }) => {
      return observable((observer) => {
        endingCalls(op);
        observer.next({ result: { type: 'data', data: { path: op.path } } });
        observer.complete();
      });
    },
  ];

  const next1 = vi.fn();
  const next2 = vi.fn();
  createChain<AnyRouter, unknown, unknown>({
    links,
    op: queryOp({
      id: 1,
      context: {},
      path: 'mutate',
      type: 'mutation',
    }),
  }).subscribe({ next: next1 });
  createChain<AnyRouter, unknown, unknown>({
    links,
    op: queryOp({
      id: 2,
      context: {},
      path: 'mutate',
      type: 'mutation',
    }),
  }).subscribe({ next: next2 });

  expect(endingCalls).toHaveBeenCalledTimes(2);
  expect(next1).toHaveBeenCalledTimes(1);
  expect(next2).toHaveBeenCalledTimes(1);
});

test('dedupe shares one retry sequence between merged calls; leaving keeps the other', async () => {
  const endingAttempts = vi.fn();
  let attempt = 0;
  const links: OperationLink<AnyRouter, any, any>[] = [
    dedupeLink()(null as any),
    retryLink<AnyRouter>({ retry: () => true, retryDelayMs: () => 100 })(
      null as any,
    ) as OperationLink<AnyRouter, any, any>,
    () => {
      return observable((observer) => {
        const current = ++attempt;
        endingAttempts(current);
        if (current === 1) {
          queueMicrotask(() => {
            observer.error(new TRPCClientError('first attempt fails'));
          });
          return;
        }
        const timer = setTimeout(() => {
          observer.next({
            result: { type: 'data', data: { attempt: current } },
          });
          observer.complete();
        }, 5);
        return () => clearTimeout(timer);
      });
    },
  ];

  const nextA = vi.fn();
  const nextB = vi.fn();
  const callA = createChain<AnyRouter, unknown, unknown>({
    links,
    op: queryOp({ id: 1, context: {}, path: 'retry' }),
  });
  createChain<AnyRouter, unknown, unknown>({
    links,
    op: queryOp({ id: 2, context: {}, path: 'retry' }),
  }).subscribe({ next: nextB });

  const subscriptionA = callA.subscribe({ next: nextA });
  // The first attempt fails on a microtask and retry waits 100ms; leave now.
  subscriptionA.unsubscribe();

  await vi.waitFor(() => {
    expect(nextB).toHaveBeenCalledTimes(1);
  });
  expect(nextA).not.toHaveBeenCalled();
  // One shared retry loop: the failed first attempt and the successful second.
  expect(endingAttempts.mock.calls.map((call) => call[0])).toEqual([1, 2]);
  expect(nextB.mock.calls[0]?.[0]).toMatchObject({
    result: { data: { attempt: 2 } },
  });
});
