import type { Pool } from 'pg';
import type { Logger } from 'pino';

import { hashChatIdForLog } from './auth.ts';
import {
  deleteAllByChat,
  markDeliveryDropped,
  markDeliveryRetry,
  markDeliverySent,
  takeDueDeliveries,
} from './store.ts';
import type { TelegramClient } from './telegram.ts';

export const DISPATCH_MAX_ATTEMPTS = 5;
const DEFAULT_BATCH_SIZE = 30;
const BASE_RETRY_BACKOFF_MS = 30_000;

export interface DispatchBatchResult {
  attempted: number;
  sent: number;
  retried: number;
  dropped: number;
  rateLimited: boolean;
}

export interface DispatchDeps {
  pool: Pool;
  telegram: TelegramClient;
  paceMs: number;
  batchSize?: number | undefined;
  maxAttempts?: number | undefined;
  nowMs?: (() => number) | undefined;
  sleep?: ((ms: number, signal?: AbortSignal) => Promise<void>) | undefined;
  logger?: Logger | undefined;
}

function defaultSleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason);
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

function retryDelayMs(attemptAfterFailure: number): number {
  const factor = 2 ** Math.max(0, attemptAfterFailure - 1);
  return Math.min(BASE_RETRY_BACKOFF_MS * factor, 15 * 60_000);
}

/**
 * Drain due deliveries strictly in priority order (P0 Protection > P1 DAO Rewards > P2 Proposals).
 * On 403 (user blocked bot), purges all subscriptions for that chat_id and scrubs pending rows.
 * On 429, honors retry_after and stops the current batch immediately to avoid amplifying throttling.
 */
export async function dispatchDueDeliveries(
  deps: DispatchDeps,
  signal?: AbortSignal,
): Promise<DispatchBatchResult> {
  const nowMs = deps.nowMs ?? (() => Date.now());
  const sleep = deps.sleep ?? defaultSleep;
  const maxAttempts = deps.maxAttempts ?? DISPATCH_MAX_ATTEMPTS;
  const batchSize = deps.batchSize ?? DEFAULT_BATCH_SIZE;

  const due = await takeDueDeliveries(deps.pool, batchSize, maxAttempts, nowMs());
  const result: DispatchBatchResult = {
    attempted: 0,
    sent: 0,
    retried: 0,
    dropped: 0,
    rateLimited: false,
  };

  const blockedChats = new Set<string>();

  for (let idx = 0; idx < due.length; idx += 1) {
    if (signal?.aborted) break;
    const item = due[idx]!;
    if (blockedChats.has(item.chatId)) continue;
    result.attempted += 1;

    const outcome = await deps.telegram.sendMessage(item.chatId, item.messageText, signal);
    if (outcome.ok) {
      await markDeliverySent(deps.pool, item.dedupeKey, nowMs());
      result.sent += 1;
    } else if (outcome.kind === 'blocked') {
      blockedChats.add(item.chatId);
      await markDeliveryDropped(deps.pool, item.dedupeKey, 'telegram_403_blocked');
      await deleteAllByChat(deps.pool, item.chatId);
      deps.logger?.info(
        { chatHash: hashChatIdForLog(item.chatId) },
        'purged Telegram subscriptions after HTTP 403 blocked',
      );
      result.dropped += 1;
    } else if (outcome.kind === 'rate_limited') {
      const nextAt = nowMs() + outcome.retryAfterSeconds * 1000;
      await markDeliveryRetry(
        deps.pool,
        item.dedupeKey,
        `telegram_429_retry_after_${outcome.retryAfterSeconds}s`,
        nextAt,
        maxAttempts,
      );
      result.retried += 1;
      result.rateLimited = true;
      break;
    } else {
      const nextAttempt = item.attempts + 1;
      const nextAt = nowMs() + retryDelayMs(nextAttempt);
      await markDeliveryRetry(deps.pool, item.dedupeKey, outcome.message, nextAt, maxAttempts);
      if (nextAttempt >= maxAttempts) result.dropped += 1;
      else result.retried += 1;
    }

    if (idx + 1 < due.length && deps.paceMs > 0 && !signal?.aborted) {
      await sleep(deps.paceMs, signal);
    }
  }

  return result;
}
