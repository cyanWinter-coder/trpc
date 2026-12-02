import type { Encoder } from './encoder';
import { RequestManager } from './requestManager';
import { WsClient } from './wsClient';

type Listener = (event: any) => void;

/**
 * A controllable WebSocket stand-in. Frames are recorded as raw text; the
 * default JSON encoder's frames can be read back through `frames`, which
 * flattens batched arrays the way the client sends them.
 */
class MockWebSocket {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSING = 2;
  static readonly CLOSED = 3;

  readonly CONNECTING = 0;
  readonly OPEN = 1;
  readonly CLOSING = 2;
  readonly CLOSED = 3;

  readyState = MockWebSocket.CONNECTING;
  binaryType = '';
  readonly rawSent: string[] = [];
  private readonly listeners = new Map<string, Set<Listener>>();

  constructor(readonly url: string) {}

  addEventListener(type: string, fn: Listener) {
    let set = this.listeners.get(type);
    if (!set) {
      set = new Set();
      this.listeners.set(type, set);
    }
    set.add(fn);
  }

  removeEventListener(type: string, fn: Listener) {
    this.listeners.get(type)?.delete(fn);
  }

  send(data: unknown) {
    this.rawSent.push(String(data));
  }

  close() {
    if (this.readyState === MockWebSocket.CLOSED) return;
    this.readyState = MockWebSocket.CLOSED;
    this.emit('close', { code: 1000, wasClean: true });
  }

  open() {
    this.readyState = MockWebSocket.OPEN;
    this.emit('open', {});
  }

  receive(message: unknown) {
    this.receiveText(JSON.stringify(message));
  }

  receiveText(data: string | ArrayBuffer | Uint8Array) {
    this.emit('message', { data });
  }

  closeHard(code = 1006) {
    this.readyState = MockWebSocket.CLOSED;
    this.emit('close', { code, wasClean: false });
  }

  /** Parsed JSON frames sent by the client, with batches flattened. */
  get frames(): any[] {
    const frames: any[] = [];
    for (const text of this.rawSent) {
      if (text === 'PING' || text === 'PONG') continue;
      const parsed = JSON.parse(text);
      for (const message of Array.isArray(parsed) ? parsed : [parsed]) {
        frames.push(message);
      }
    }
    return frames;
  }

  private emit(type: string, event: any) {
    for (const fn of [...(this.listeners.get(type) ?? [])]) {
      fn(event);
    }
  }
}

const tick = (ms = 1) =>
  new Promise<void>((resolve) => setTimeout(resolve, ms));

const identityTransformer: any = {
  input: { serialize: (value: unknown) => value },
  output: { deserialize: (value: unknown) => value },
};

async function createHarness(options: { encoder?: Encoder } = {}) {
  const sockets: MockWebSocket[] = [];
  class TestWebSocket extends MockWebSocket {
    constructor(url: string) {
      super(url);
      sockets.push(this);
    }
  }

  const client = new WsClient({
    url: 'ws://mock',
    WebSocket: TestWebSocket as unknown as typeof WebSocket,
    lazy: { enabled: false, closeMs: 0 },
    retryDelayMs: () => 0,
    ...(options.encoder ? { experimental_encoder: options.encoder } : {}),
  });

  await vi.waitFor(() => expect(sockets).toHaveLength(1));
  const first = sockets[0]!;
  first.open();
  await vi.waitFor(() =>
    expect(client.connectionState.get().state).toBe('pending'),
  );

  return { client, sockets, first };
}

async function openNextSocket(sockets: MockWebSocket[], afterCount: number) {
  await vi.waitFor(() => expect(sockets).toHaveLength(afterCount + 1));
  const socket = sockets[sockets.length - 1]!;
  socket.open();
  await tick(5);
  return socket;
}

function startSubscription(client: WsClient, path: string) {
  const events: any[] = [];
  const subscription = client
    .request({
      op: {
        id: Math.floor(Math.random() * 1_000_000),
        type: 'subscription',
        path,
        input: undefined,
        signal: undefined,
      },
      transformer: identityTransformer,
    })
    .subscribe({
      next: (envelope) => events.push(envelope),
      complete: vi.fn(),
      error: vi.fn(),
    });
  return {
    events,
    unsubscribe: () => subscription.unsubscribe(),
  };
}

function managerOf(client: WsClient): RequestManager {
  return (client as any).requestManager as RequestManager;
}

test('RequestManager stamps the connection generation on flush and resets it on requeue', () => {
  const manager = new RequestManager({ onIdle: () => null });
  const message: any = {
    id: 7,
    method: 'query',
    params: { path: 'test', input: undefined },
  };
  manager.register(message, {
    next: vi.fn(),
    complete: vi.fn(),
    error: vi.fn(),
  });

  const [request] = manager.flush({} as WebSocket, 42);
  expect(request?.generation).toBe(42);
  expect(manager.getPendingRequest(7)?.generation).toBe(42);

  manager.requeue(message, 8);
  const [queued] = manager.getOutgoingRequests();
  expect(queued?.id).toBe('8');
  expect(queued?.generation).toBe(0);
  expect(manager.getPendingRequest(7)).toBeUndefined();
});

test('a cancelled subscription is removed immediately and never replayed on a later generation', async () => {
  const harness = await createHarness();
  const { client, sockets, first: s1 } = harness;
  try {
    const sub = startSubscription(client, 'cancel-me');
    await vi.waitFor(() =>
      expect(
        s1.frames.some(
          (frame) =>
            frame.method === 'subscription' &&
            frame.params?.path === 'cancel-me',
        ),
      ).toBe(true),
    );
    const wireId = s1.frames.find(
      (frame) => frame.method === 'subscription',
    )!.id;
    s1.receive({ id: wireId, result: { type: 'started' } });
    await tick();

    sub.unsubscribe();

    // Cancellation removes the request at once and stops it on its socket.
    await vi.waitFor(() =>
      expect(
        s1.rawSent.some((text) =>
          text.includes('"method":"subscription.stop"'),
        ),
      ).toBe(true),
    );
    const manager = managerOf(client);
    expect(manager.getPendingRequest(wireId)).toBeUndefined();
    expect(manager.getOutgoingRequests()).toEqual([]);
    expect(manager.getDrainingRequests()).toEqual([]);

    // The socket is lost and the client reconnects to a new generation.
    s1.closeHard();
    const s2 = await openNextSocket(sockets, 1);
    await tick(10);

    // The cancelled subscription must not be replayed on the new generation.
    expect(
      s2.frames.filter(
        (frame) =>
          frame.method === 'subscription' && frame.params?.path === 'cancel-me',
      ),
    ).toEqual([]);
    expect(manager.getPendingRequests()).toEqual([]);
    expect(manager.getOutgoingRequests()).toEqual([]);
    expect(manager.getDrainingRequests()).toEqual([]);
  } finally {
    await client.close().catch(() => null);
  }
});

test('a surviving subscription is kept across a lost socket and resumed on the new generation', async () => {
  const { client, sockets, first: s1 } = await createHarness();
  try {
    const sub = startSubscription(client, 'resume-me');
    await vi.waitFor(() =>
      expect(
        s1.frames.some(
          (frame) =>
            frame.method === 'subscription' &&
            frame.params?.path === 'resume-me',
        ),
      ).toBe(true),
    );
    const wireId = s1.frames.find(
      (frame) => frame.method === 'subscription',
    )!.id;

    s1.receive({ id: wireId, result: { type: 'started' } });
    s1.receive({
      id: wireId,
      result: { type: 'data', id: 'evt-1', data: 'one' },
    });
    await vi.waitFor(() =>
      expect(sub.events).toContainEqual({
        result: { type: 'data', id: 'evt-1', data: 'one' },
      }),
    );

    // Hard loss of the active socket: the subscription is recoverable.
    s1.closeHard();
    const s2 = await openNextSocket(sockets, 1);

    await vi.waitFor(() =>
      expect(s2.frames.some((frame) => frame.method === 'subscription')).toBe(
        true,
      ),
    );
    const replay = s2.frames.find((frame) => frame.method === 'subscription')!;
    // The same logical subscription is re-sent with its wire id and the
    // last tracked event id so the server resumes from there.
    expect(replay.id).toBe(wireId);
    expect(replay.params.lastEventId).toBe('evt-1');

    s2.receive({ id: replay.id, result: { type: 'started' } });
    s2.receive({
      id: replay.id,
      result: { type: 'data', data: 'after-reconnect' },
    });
    await vi.waitFor(() =>
      expect(sub.events).toContainEqual({
        result: { type: 'data', data: 'after-reconnect' },
      }),
    );

    sub.unsubscribe();
    await tick();
    expect(
      s2.rawSent.some((text) => text.includes('"method":"subscription.stop"')),
    ).toBe(true);
  } finally {
    await client.close().catch(() => null);
  }
});

test('a frame whose id matches but whose generation is stale is not delivered', async () => {
  const { client, first: s1 } = await createHarness();
  try {
    const sub = startSubscription(client, 'generation-fence');
    await vi.waitFor(() =>
      expect(s1.frames.some((frame) => frame.method === 'subscription')).toBe(
        true,
      ),
    );
    const wireId = s1.frames.find(
      (frame) => frame.method === 'subscription',
    )!.id;
    s1.receive({ id: wireId, result: { type: 'started' } });
    await tick();

    const request = managerOf(client).getPendingRequest(wireId)!;
    expect(request.generation).toBeGreaterThan(0);

    // Simulate the request being owned by a newer connection generation while
    // a late frame for the same id still arrives on the old socket.
    request.generation = request.generation + 1;
    s1.receive({
      id: wireId,
      result: { type: 'data', data: 'stale-generation-frame' },
    });
    await tick();
    expect(
      sub.events.some((event) =>
        JSON.stringify(event).includes('stale-generation-frame'),
      ),
    ).toBe(false);

    // A frame from the generation the request is actually bound to is delivered.
    request.generation = request.generation - 1;
    s1.receive({
      id: wireId,
      result: { type: 'data', data: 'current-generation-frame' },
    });
    await vi.waitFor(() =>
      expect(sub.events).toContainEqual({
        result: { type: 'data', data: 'current-generation-frame' },
      }),
    );

    sub.unsubscribe();
  } finally {
    await client.close().catch(() => null);
  }
});

test('custom encoders still carry query responses through generation validation', async () => {
  const encoder: Encoder = {
    encode: (data) => `tRPC-custom:${JSON.stringify(data)}`,
    decode: (data) => JSON.parse(String(data).replace(/^tRPC-custom:/, '')),
  };
  const { client, first: s1 } = await createHarness({ encoder });
  try {
    const events: any[] = [];
    const subscription = client
      .request({
        op: {
          id: 42,
          type: 'query',
          path: 'encoded',
          input: undefined,
          signal: undefined,
        },
        transformer: identityTransformer,
      })
      .subscribe({
        next: (envelope) => events.push(envelope),
        complete: vi.fn(),
        error: vi.fn(),
      });

    await vi.waitFor(() =>
      expect(s1.rawSent.some((text) => text.startsWith('tRPC-custom:'))).toBe(
        true,
      ),
    );
    const outgoing = JSON.parse(
      s1.rawSent
        .find((text) => text.startsWith('tRPC-custom:'))!
        .slice('tRPC-custom:'.length),
    );
    expect(outgoing).toMatchObject({
      id: 1,
      method: 'query',
      params: { path: 'encoded' },
    });

    s1.receiveText(
      encoder.encode({ id: 1, result: { type: 'data', data: 'encoded-ok' } }),
    );
    await vi.waitFor(() =>
      expect(events).toContainEqual({
        result: { type: 'data', data: 'encoded-ok' },
      }),
    );
    subscription.unsubscribe();
  } finally {
    await client.close().catch(() => null);
  }
});
