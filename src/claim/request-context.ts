import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';

const REQUEST_ID_RE = /^[a-zA-Z0-9._-]{8,128}$/;

const requestIdStorage = new AsyncLocalStorage<string>();

export function normalizeRequestId(raw: string | string[] | undefined): string {
  const candidate = Array.isArray(raw) ? raw[0] : raw;
  const trimmed = candidate?.trim();
  if (trimmed !== undefined && REQUEST_ID_RE.test(trimmed)) {
    return trimmed;
  }
  return randomUUID();
}

export function runWithRequestId<T>(requestId: string, fn: () => T): T {
  return requestIdStorage.run(requestId, fn);
}

export function currentRequestId(): string | undefined {
  return requestIdStorage.getStore();
}
