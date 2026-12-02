// @vitest-environment node
import {
  createTRPCUntypedClient,
  httpBatchLink,
  retryLink,
  TRPCClientError,
} from '@trpc/client';
import { createDeferred } from '@trpc/server/unstable-core-do-not-import';
import { describe, expect, test, vi } from 'vitest';
import type { FetchEsque } from '../internals/types';

function jsonResponse(body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status: 200,
    headers: { 'content-type': 'application/json' },
  });
}

function batchPath(url: RequestInfo | URL | string): string {
  return new URL(String(url)).pathname.split('/').pop() ?? '';
}

describe('httpBatchLink response dispatch', () => {
  test('dispatches id-addressed entries by call id regardless of array order', async () => {
    const fetch = vi.fn<FetchEsque>(async () =>
      // The two calls are the client's first requests, so their op ids are
      // 1 (path "a") and 2 (path "b"). The gateway returns them swapped.
      jsonResponse([
        { id: 2, result: { data: 'B-value' } },
        { id: 1, result: { data: 'A-value' } },
      ]),
    );
    const client = createTRPCUntypedClient({
      links: [httpBatchLink({ url: 'http://localhost/trpc', fetch })],
    });

    const [a, b] = await Promise.all([client.query('a'), client.query('b')]);

    expect({ a, b }).toEqual({ a: 'A-value', b: 'B-value' });
  });

  test('keeps positional dispatch for the standard batch response (no ids)', async () => {
    const fetch = vi.fn<FetchEsque>(async () =>
      jsonResponse([
        { result: { data: 'first' } },
        { result: { data: 'second' } },
      ]),
    );
    const client = createTRPCUntypedClient({
      links: [httpBatchLink({ url: 'http://localhost/trpc', fetch })],
    });

    const [a, b] = await Promise.all([client.query('a'), client.query('b')]);

    expect({ a, b }).toEqual({ a: 'first', b: 'second' });
    expect(fetch).toHaveBeenCalledTimes(1);
  });

  test('a failed id-addressed entry rejects only its own call', async () => {
    const fetch = vi.fn<FetchEsque>(async () =>
      jsonResponse([
        { id: 3, result: { data: 'third' } },
        {
          id: 2,
          error: {
            message: 'nope',
            code: -32600,
            data: { code: 'BAD_REQUEST', httpStatus: 400, path: 'fail' },
          },
        },
        { id: 1, result: { data: 'first' } },
      ]),
    );
    const client = createTRPCUntypedClient({
      links: [httpBatchLink({ url: 'http://localhost/trpc', fetch })],
    });

    const results = await Promise.allSettled([
      client.query('ok-one'),
      client.query('fail'),
      client.query('ok-three'),
    ]);

    expect(results.map((result) => result.status)).toEqual([
      'fulfilled',
      'rejected',
      'fulfilled',
    ]);
    expect((results[0] as PromiseFulfilledResult<unknown>).value).toBe('first');
    expect((results[2] as PromiseFulfilledResult<unknown>).value).toBe('third');
    const error = (results[1] as PromiseRejectedResult).reason as {
      data?: { path?: string };
    };
    expect(error).toBeInstanceOf(TRPCClientError);
    expect(error.data?.path).toBe('fail');
  });

  test('a missing response entry fails only that call and never stalls the batch', async () => {
    // The server/gateway answers a 3-call batch with only 2 entries.
    const fetch = vi.fn<FetchEsque>(async () =>
      jsonResponse([{ result: { data: 'one' } }, { result: { data: 'two' } }]),
    );
    const client = createTRPCUntypedClient({
      links: [httpBatchLink({ url: 'http://localhost/trpc', fetch })],
    });

    const results = await Promise.allSettled([
      client.query('one'),
      client.query('two'),
      client.query('three'),
    ]);

    expect(results.map((result) => result.status)).toEqual([
      'fulfilled',
      'fulfilled',
      'rejected',
    ]);
    expect((results[0] as PromiseFulfilledResult<unknown>).value).toBe('one');
    expect((results[1] as PromiseFulfilledResult<unknown>).value).toBe('two');
    const error = (results[2] as PromiseRejectedResult).reason as {
      message: string;
    };
    expect(error).toBeInstanceOf(TRPCClientError);
    expect(error.message).toContain('three');
  });

  test('cancelling one member terminates only it while siblings keep their result', async () => {
    const firstController = new AbortController();
    const secondController = new AbortController();
    const body = createDeferred<unknown>();
    const reading = createDeferred<AbortSignal>();
    const fetch = vi.fn<FetchEsque>(async (_url, init) => {
      const signal = init?.signal;
      if (!signal) {
        throw new Error('Missing fetch signal');
      }
      reading.resolve(signal);
      return {
        ok: true,
        json: () => body.promise,
      };
    });
    const client = createTRPCUntypedClient({
      links: [httpBatchLink({ url: 'http://localhost/trpc', fetch })],
    });

    const first = client.query('a', undefined, {
      signal: firstController.signal,
    });
    const second = client.query('b', undefined, {
      signal: secondController.signal,
    });
    const fetchSignal = await reading.promise;

    firstController.abort();
    // The shared batch request stays alive for the non-cancelled member.
    expect(fetchSignal.aborted).toBe(false);

    // The cancelled call settles immediately with an abort error.
    const firstError = (await first.catch((error) => error)) as {
      cause?: { name?: string };
    };
    expect(firstError).toBeInstanceOf(TRPCClientError);
    expect(firstError.cause?.name).toBe('AbortError');

    // The sibling still receives the batch's result.
    body.resolve([{ result: { data: 'A' } }, { result: { data: 'B' } }]);
    await expect(second).resolves.toBe('B');
    expect(fetchSignal.aborted).toBe(false);
  });

  test('retryLink retries only the failed call and never re-runs a successful sibling', async () => {
    const requestedPaths: string[] = [];
    let batchCount = 0;
    const fetch = vi.fn<FetchEsque>(async (url) => {
      const path = batchPath(url);
      requestedPaths.push(path);
      batchCount += 1;
      if (batchCount === 1) {
        expect(path).toBe('ok,fail');
        return jsonResponse([
          { result: { data: 'ok-result' } },
          {
            error: {
              message: 'boom',
              code: -32000,
              data: {
                code: 'INTERNAL_SERVER_ERROR',
                httpStatus: 500,
                path: 'fail',
              },
            },
          },
        ]);
      }
      expect(path).toBe('fail');
      return jsonResponse([{ result: { data: 'fail-result' } }]);
    });
    const client = createTRPCUntypedClient({
      links: [
        retryLink({ retry: () => true, retryDelayMs: () => 0 }),
        httpBatchLink({ url: 'http://localhost/trpc', fetch }),
      ],
    });

    const results = await Promise.allSettled([
      client.query('ok'),
      client.query('fail'),
    ]);

    expect(results).toEqual([
      { status: 'fulfilled', value: 'ok-result' },
      { status: 'fulfilled', value: 'fail-result' },
    ]);
    // The successful call was part of exactly one batch; only the failed
    // call was sent again in its own retry batch.
    expect(requestedPaths).toEqual(['ok,fail', 'fail']);
  });
});
