// @vitest-environment node
import { setTimeout as sleep } from 'node:timers/promises';
import { testServerAndClientResource } from '../../__tests__/testClientResource';
import { initTRPC } from '@trpc/server';
import { z } from 'zod';
import { createTRPCUntypedClient } from '../../createTRPCUntypedClient';
import { httpLink } from '../httpLink';
import { dedupeLink } from './dedupeLink';

test('dedupe over HTTP: aborting one merged query does not cancel the other', async () => {
  const serverCalls = vi.fn();
  const t = initTRPC.create();
  const appRouter = t.router({
    slow: t.procedure.input(z.string()).query(async () => {
      serverCalls();
      // Long enough that the first caller aborts while the request is in flight.
      await sleep(150);
      return 'done';
    }),
  });

  await using ctx = testServerAndClientResource(appRouter);
  const client = createTRPCUntypedClient({
    links: [dedupeLink(), httpLink({ url: ctx.httpUrl })],
  });

  const firstCaller = new AbortController();
  const secondCaller = new AbortController();
  const first = client.query('slow', 'world', {
    signal: firstCaller.signal,
  });
  const second = client.query('slow', 'world', {
    signal: secondCaller.signal,
  });

  // Both calls merge into one shared HTTP request.
  await vi.waitFor(
    () => {
      expect(serverCalls).toHaveBeenCalledTimes(1);
    },
    { timeout: 10_000 },
  );

  // The first waiter cancels its own call...
  firstCaller.abort();

  // ...only it rejects; the shared execution keeps running for the other.
  await expect(first).rejects.toThrow();
  await expect(second).resolves.toBe('done');
  expect(serverCalls).toHaveBeenCalledTimes(1);

  secondCaller.abort();
}, 20_000);
