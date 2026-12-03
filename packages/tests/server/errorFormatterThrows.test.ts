// @vitest-environment node
import { testServerAndClientResource } from '@trpc/client/__tests__/testClientResource';
import { waitError } from '@trpc/server/__tests__/waitError';
import { TRPCClientError } from '@trpc/client';
import { initTRPC, TRPCError, type AnyRouter } from '@trpc/server';
import { fetchRequestHandler } from '@trpc/server/adapters/fetch';
import { makeResource } from '@trpc/server/unstable-core-do-not-import';

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function collect(iterable: AsyncIterable<unknown>) {
  const values: unknown[] = [];
  for await (const value of iterable) {
    values.push(value);
  }
  return values;
}

const t = initTRPC.create({
  errorFormatter: ({ shape, error }) => {
    if (error.code === 'CONFLICT') {
      throw new Error('Formatter failed');
    }
    return shape;
  },
});
const router = t.router({
  fails: t.procedure.query(() => {
    throw new TRPCError({ code: 'CONFLICT', message: 'Taken' });
  }),
  streamFails: t.procedure.query(async function* () {
    yield 1;
    throw new TRPCError({ code: 'CONFLICT', message: 'Taken' });
  }),
  slow: t.procedure.query(async function* () {
    yield 'a';
    await sleep(20);
    yield 'b';
  }),
  onEvent: t.procedure.subscription(async function* () {
    yield 1;
    throw new TRPCError({ code: 'CONFLICT', message: 'Taken' });
  }),
});

/** The code-only safe shape a CONFLICT error degrades to */
const conflictFallback = { code: 'CONFLICT', httpStatus: 409 } as const;

function expectFormatterFailureReported(
  reports: readonly (readonly [unknown])[],
  path: string,
) {
  expect(reports.map(([opts]) => opts)).toContainEqual(
    expect.objectContaining({
      path,
      error: expect.objectContaining({
        code: 'INTERNAL_SERVER_ERROR',
        message: 'Formatter failed',
      }),
    }),
  );
}

async function rawFetch(appRouter: AnyRouter, path: string) {
  return fetchRequestHandler({
    endpoint: '',
    req: new Request(`http://localhost/${path}`),
    router: appRouter,
    createContext: () => ({}),
  });
}

test('a throwing errorFormatter answers over httpLink with the original code and status', async () => {
  await using ctx = testServerAndClientResource(router, {
    clientLink: 'httpLink',
  });

  const error = await waitError(
    ctx.client.fails.query(undefined, { signal: AbortSignal.timeout(1000) }),
    TRPCClientError,
  );

  // the formatter's own message must not reach the client; the safe shape
  // keeps the original CONFLICT code and its 409 status
  expect(error.message).toBe('CONFLICT');
  expect(error.data).toEqual(conflictFallback);
  expect(JSON.stringify(error.shape)).not.toContain('Formatter failed');
  expect(
    (error.meta as { response?: Response } | undefined)?.response?.status,
  ).toBe(409);

  // the original error and the formatter failure are both reported with the call
  expect(ctx.onErrorSpy.mock.calls.map(([opts]) => opts)).toEqual([
    expect.objectContaining({
      path: 'fails',
      error: expect.objectContaining({ code: 'CONFLICT', message: 'Taken' }),
    }),
    expect.objectContaining({
      path: 'fails',
      error: expect.objectContaining({
        code: 'INTERNAL_SERVER_ERROR',
        message: 'Formatter failed',
      }),
    }),
  ]);
});

test('a throwing errorFormatter answers over httpBatchLink with the original code and status', async () => {
  await using ctx = testServerAndClientResource(router, {
    clientLink: 'httpBatchLink',
  });

  const error = await waitError(ctx.client.fails.query(), TRPCClientError);
  expect(error.message).toBe('CONFLICT');
  expect(error.data).toEqual(conflictFallback);
  expect(
    (error.meta as { response?: Response } | undefined)?.response?.status,
  ).toBe(409);
  expectFormatterFailureReported(ctx.onErrorSpy.mock.calls, 'fails');
});

test('a throwing errorFormatter fails only its own streamed value over httpBatchStreamLink', async () => {
  await using ctx = testServerAndClientResource(router, {
    clientLink: 'httpBatchStreamLink',
  });

  const [stream, slow] = await Promise.all([
    ctx.client.streamFails.query(),
    ctx.client.slow.query(),
  ]);

  const error = await waitError(collect(stream), TRPCClientError);
  expect(error.message).toBe('CONFLICT');
  expect(error.data).toEqual(conflictFallback);
  expect(await collect(slow)).toEqual(['a', 'b']);
  expectFormatterFailureReported(ctx.onErrorSpy.mock.calls, 'streamFails');
});

test('a throwing errorFormatter fails only its own call over httpBatchStreamLink', async () => {
  await using ctx = testServerAndClientResource(router, {
    clientLink: 'httpBatchStreamLink',
  });

  const [error, slow] = await Promise.all([
    waitError(ctx.client.fails.query(), TRPCClientError),
    ctx.client.slow.query(),
  ]);

  expect(error.message).toBe('CONFLICT');
  expect(error.data).toEqual(conflictFallback);
  expect(await collect(slow)).toEqual(['a', 'b']);
  expectFormatterFailureReported(ctx.onErrorSpy.mock.calls, 'fails');
});

test('a throwing onError does not stop the fallback over httpBatchStreamLink', async () => {
  await using ctx = testServerAndClientResource(router, {
    clientLink: 'httpBatchStreamLink',
    server: {
      onError: ({ error }) => {
        if (error.message === 'Formatter failed') {
          throw new Error('onError failed');
        }
      },
    },
  });

  const [stream, slow] = await Promise.all([
    ctx.client.streamFails.query(),
    ctx.client.slow.query(),
  ]);

  const error = await waitError(collect(stream), TRPCClientError);
  expect(error.data).toEqual(conflictFallback);
  expect(await collect(slow)).toEqual(['a', 'b']);
});

test('a throwing errorFormatter still sends the error over httpSubscriptionLink', async () => {
  await using ctx = testServerAndClientResource(router, {
    clientLink: 'httpSubscriptionLink',
  });

  const onError = vi.fn();
  const subscription = ctx.client.onEvent.subscribe(undefined, {
    onError,
  });
  using _subscription = makeResource(subscription, () =>
    subscription.unsubscribe(),
  );

  // CONFLICT/409 is not retryable, so the subscription gets its error once
  await vi.waitFor(() => expect(onError).toHaveBeenCalledTimes(1));
  expect(onError.mock.calls[0]![0].data).toEqual(conflictFallback);
  expectFormatterFailureReported(ctx.onErrorSpy.mock.calls, 'onEvent');
});

test('an errorFormatter that throws a sensitive object degrades to the safe shape without leaking it', async () => {
  const secretCrash = {
    secret: 'formatter-secret-value',
    nested: { token: 'formatter-token' },
  };
  const hardT = initTRPC.create({
    errorFormatter: () => {
      throw secretCrash;
    },
  });
  const hardRouter = hardT.router({
    missing: hardT.procedure.query(() => {
      throw new TRPCError({ code: 'NOT_FOUND', message: 'gone' });
    }),
  });

  // the Fetch adapter must answer instead of rejecting with the thrown object
  const res = await rawFetch(hardRouter, 'missing');
  expect(res.status).toBe(404);
  const text = await res.text();
  const body = JSON.parse(text) as {
    error: { code: number; message: string; data: unknown };
  };
  expect(body.error).toEqual({
    code: -32004,
    message: 'NOT_FOUND',
    data: { code: 'NOT_FOUND', httpStatus: 404 },
  });
  expect(text).not.toContain('formatter-secret-value');
  expect(text).not.toContain('formatter-token');

  // the real Node server + client gets the same safe shape
  await using ctx = testServerAndClientResource(hardRouter, {
    clientLink: 'httpLink',
  });
  const error = await waitError(ctx.client.missing.query(), TRPCClientError);
  expect(error.message).toBe('NOT_FOUND');
  expect(error.data).toEqual({ code: 'NOT_FOUND', httpStatus: 404 });
  expect(JSON.stringify(error.shape)).not.toContain('formatter-secret-value');
  expect(ctx.onErrorSpy).toHaveBeenCalled();
});

test('sensitive fields on a thrown cause never enter the default error shape', async () => {
  const sanitizedT = initTRPC.create({ isDev: false });
  const sanitizedRouter = sanitizedT.router({
    secretCause: sanitizedT.procedure.query(() => {
      throw {
        message: 'query failed for user admin',
        password: 'hunter2-secret',
        data: { apiKey: 'sk-live-secret' },
      };
    }),
  });

  const res = await rawFetch(sanitizedRouter, 'secretCause');
  expect(res.status).toBe(500);
  const text = await res.text();
  expect(text).not.toContain('hunter2-secret');
  expect(text).not.toContain('sk-live-secret');

  const body = JSON.parse(text) as { error: { data: unknown } };
  expect(body.error.data).toEqual({
    code: 'INTERNAL_SERVER_ERROR',
    httpStatus: 500,
    path: 'secretCause',
  });

  await using ctx = testServerAndClientResource(sanitizedRouter, {
    clientLink: 'httpLink',
  });
  const error = await waitError(
    ctx.client.secretCause.query(),
    TRPCClientError,
  );
  expect(error.data).toMatchObject({
    code: 'INTERNAL_SERVER_ERROR',
    httpStatus: 500,
  });
  expect(JSON.stringify(error.shape)).not.toContain('hunter2-secret');
  expect(JSON.stringify(error.shape)).not.toContain('sk-live-secret');
});

test('business, unknown and cancellation errors stay distinguishable by code and HTTP status', async () => {
  const classifiedT = initTRPC.create();
  const classifiedRouter = classifiedT.router({
    business: classifiedT.procedure.query(() => {
      throw new TRPCError({ code: 'CONFLICT', message: 'Taken' });
    }),
    unknown: classifiedT.procedure.query(() => {
      throw new Error('something broke');
    }),
    cancelled: classifiedT.procedure.query(() => {
      throw new DOMException('The operation was aborted', 'AbortError');
    }),
  });

  await using ctx = testServerAndClientResource(classifiedRouter, {
    clientLink: 'httpLink',
  });

  const [business, unknown, cancelled] = await Promise.all([
    waitError(ctx.client.business.query(), TRPCClientError),
    waitError(ctx.client.unknown.query(), TRPCClientError),
    waitError(ctx.client.cancelled.query(), TRPCClientError),
  ]);

  expect(business.data).toMatchObject({ code: 'CONFLICT', httpStatus: 409 });
  expect(
    (business.meta as { response?: Response } | undefined)?.response?.status,
  ).toBe(409);

  expect(unknown.data).toMatchObject({
    code: 'INTERNAL_SERVER_ERROR',
    httpStatus: 500,
  });
  expect(
    (unknown.meta as { response?: Response } | undefined)?.response?.status,
  ).toBe(500);

  expect(cancelled.data).toMatchObject({
    code: 'CLIENT_CLOSED_REQUEST',
    httpStatus: 499,
  });
  expect(
    (cancelled.meta as { response?: Response } | undefined)?.response?.status,
  ).toBe(499);
});

test('a client-side abort remains a cancellation without a server shape', async () => {
  const abortT = initTRPC.create();
  const abortRouter = abortT.router({
    slow: abortT.procedure.query(async () => {
      await sleep(200);
      return 'done';
    }),
  });

  await using ctx = testServerAndClientResource(abortRouter, {
    clientLink: 'httpLink',
  });

  const controller = new AbortController();
  const promise = ctx.client.slow.query(undefined, {
    signal: controller.signal,
  });
  await sleep(5);
  controller.abort();

  const error = await waitError(promise, TRPCClientError);
  expect(error.shape).toBeUndefined();
  expect(error.data).toBeUndefined();
  expect(error.cause?.name).toBe('AbortError');
});
