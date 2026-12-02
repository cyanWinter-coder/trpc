import type { TRPCResponse } from '@trpc/server/unstable-core-do-not-import';
import type { Operation } from '../types';

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

/**
 * The error envelope used when a batch call has no response entry to route
 * to it. Failing only that call keeps the rest of the batch independent.
 */
function missingBatchResponseEnvelope(op: Operation): TRPCResponse {
  return {
    error: {
      message: `Missing response for batched call to "${op.path}"`,
      code: -32603,
      data: {
        code: 'INTERNAL_SERVER_ERROR',
        httpStatus: 500,
        path: op.path,
      },
    },
  } as TRPCResponse;
}

function readCallId(entry: unknown): Operation['id'] | undefined {
  if (!isRecord(entry)) {
    return undefined;
  }
  const { id } = entry;
  return typeof id === 'number' ? id : undefined;
}

/**
 * Routes a batch HTTP response's JSON entries back to the operations that were
 * sent in the same request.
 *
 * The HTTP batch wire format is positional: the server answers call `i` with
 * entry `i` (see the batching response spec). The top-level JSON-RPC `id` is
 * optional on HTTP responses, so entries are dispatched by call identifier
 * only when every entry carries an `id` that matches one of the batch
 * operations' `id`s — this keeps id-keyed or reordered responses (e.g. from a
 * gateway) correct without changing the standard format. Otherwise the
 * positional contract is used.
 *
 * The returned array is always aligned with `batchOps`: an operation without a
 * usable entry receives a per-call error envelope instead of stalling.
 *
 * @internal
 */
export function correlateBatchJSON(
  batchOps: readonly Operation[],
  json: unknown,
): TRPCResponse[] {
  // A non-array body is an outer failure (batching disabled, context
  // creation threw, ...): every call in the batch receives that envelope.
  if (!Array.isArray(json)) {
    return batchOps.map(() => json as TRPCResponse);
  }

  const entries = json as unknown[];

  const indexById = new Map<Operation['id'], number>();
  batchOps.forEach((op, index) => {
    indexById.set(op.id, index);
  });

  const isIdAddressed =
    entries.length === batchOps.length &&
    entries.length > 0 &&
    entries.every((entry) => {
      const id = readCallId(entry);
      return id !== undefined && indexById.has(id);
    });

  if (isIdAddressed) {
    const entryById = new Map<Operation['id'], unknown>();
    for (const entry of entries) {
      entryById.set(readCallId(entry) as Operation['id'], entry);
    }
    return batchOps.map((op) => {
      const entry = entryById.get(op.id);
      return (
        (entry as TRPCResponse | undefined) ?? missingBatchResponseEnvelope(op)
      );
    });
  }

  // Standard positional batch contract.
  return batchOps.map((op, index) => {
    const entry = entries[index];
    return (
      (entry as TRPCResponse | undefined) ?? missingBatchResponseEnvelope(op)
    );
  });
}
