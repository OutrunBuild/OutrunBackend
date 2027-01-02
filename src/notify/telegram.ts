import type { Pool } from 'pg';
import type { Logger } from 'pino';

import { errorMessageOf } from '../redact.ts';
import {
  checksumEvmAddress,
  hashBindToken,
  hashChatIdForLog,
  isValidBindToken,
  normalizeEvmAddress,
} from './auth.ts';
import {
  consumeBindToken,
  deleteAllByChat,
  isValidTelegramChatId,
  listAddressesByChat,
  unbindAddressByChat,
} from './store.ts';

export interface TelegramUpdate {
  update_id: number;
  message?: {
    message_id: number;
    text?: string;
    chat: {
      id: number | string;
      type: string;
    };
  };
}

export type TelegramSendResult =
  | { ok: true }
  | { ok: false; kind: 'blocked' }
  | { ok: false; kind: 'rate_limited'; retryAfterSeconds: number }
  | { ok: false; kind: 'error'; status: number | null; message: string };

export interface TelegramClient {
  getUpdates(
    offset: number | null,
    timeoutSeconds: number,
    signal?: AbortSignal,
  ): Promise<TelegramUpdate[]>;
  sendMessage(chatId: string, text: string, signal?: AbortSignal): Promise<TelegramSendResult>;
}

const TELEGRAM_REQUEST_TIMEOUT_MS = 15_000;

export function redactBotToken(text: string, botToken: string): string {
  if (botToken.length === 0) return text;
  return text.split(botToken).join('[REDACTED_BOT_TOKEN]');
}

export function createTelegramClient(options: {
  botToken: string;
  baseUrl?: string | undefined;
  fetchImpl?: typeof fetch | undefined;
}): TelegramClient {
  const baseUrl = (options.baseUrl ?? 'https://api.telegram.org').replace(/\/+$/, '');
  const fetchImpl = options.fetchImpl ?? fetch;
  const endpoint = (method: string) => `${baseUrl}/bot${options.botToken}/${method}`;

  return {
    async getUpdates(offset, timeoutSeconds, signal) {
      const timeoutMs = (timeoutSeconds + 10) * 1000;
      const timerSignal = AbortSignal.timeout(timeoutMs);
      const reqSignal = signal !== undefined ? AbortSignal.any([signal, timerSignal]) : timerSignal;
      try {
        const res = await fetchImpl(endpoint('getUpdates'), {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({
            ...(offset !== null ? { offset } : {}),
            timeout: timeoutSeconds,
            allowed_updates: ['message'],
          }),
          signal: reqSignal,
        });
        if (!res.ok) {
          throw new Error(`telegram getUpdates HTTP ${res.status}`);
        }
        const body = (await res.json()) as { ok?: boolean; result?: TelegramUpdate[] };
        if (body.ok !== true || !Array.isArray(body.result)) {
          throw new Error('telegram getUpdates returned non-ok payload');
        }
        return body.result;
      } catch (error) {
        if (signal?.aborted) throw error;
        throw new Error(redactBotToken(errorMessageOf(error), options.botToken));
      }
    },

    async sendMessage(chatId, text, signal) {
      const timerSignal = AbortSignal.timeout(TELEGRAM_REQUEST_TIMEOUT_MS);
      const reqSignal = signal !== undefined ? AbortSignal.any([signal, timerSignal]) : timerSignal;
      try {
        const res = await fetchImpl(endpoint('sendMessage'), {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({
            chat_id: chatId,
            text,
            link_preview_options: { is_disabled: true },
          }),
          signal: reqSignal,
        });
        if (res.ok) {
          return { ok: true };
        }
        let body: {
          description?: string;
          parameters?: { retry_after?: number };
        } = {};
        try {
          body = (await res.json()) as typeof body;
        } catch {
          // Ignore non-JSON body on error responses.
        }
        if (res.status === 403) {
          return { ok: false, kind: 'blocked' };
        }
        if (res.status === 429) {
          const retryAfter = body.parameters?.retry_after;
          return {
            ok: false,
            kind: 'rate_limited',
            retryAfterSeconds:
              typeof retryAfter === 'number' && Number.isFinite(retryAfter) && retryAfter > 0
                ? Math.ceil(retryAfter)
                : 30,
          };
        }
        const desc = redactBotToken(body.description ?? `HTTP ${res.status}`, options.botToken);
        return { ok: false, kind: 'error', status: res.status, message: desc };
      } catch (error) {
        if (signal?.aborted) throw error;
        return {
          ok: false,
          kind: 'error',
          status: null,
          message: redactBotToken(errorMessageOf(error), options.botToken),
        };
      }
    },
  };
}

export interface CommandHandlerDeps {
  pool: Pool;
  telegram: TelegramClient;
  publicWebOrigin: string;
  maxAddressesPerChat: number;
  logger?: Logger | undefined;
  nowMs?: (() => number) | undefined;
}

function shortAddress(address: `0x${string}`): string {
  const checksummed = checksumEvmAddress(address);
  return `${checksummed.slice(0, 6)}...${checksummed.slice(-4)}`;
}

function helpMessage(webOrigin: string): string {
  return [
    'Outrun Notify (read-only):',
    '1) 24h Liquidity Protection Window opened',
    '2) DAO Cycle Reward nearing claim window expiry',
    '3) New DAO Proposal in a community you hold or delegate in',
    '',
    'Commands:',
    '/list — view bound addresses',
    '/unbind 0x... — unbind one address',
    '/stop — delete all bindings for this chat',
    '',
    `Bind from ${webOrigin}/portfolio (free signature, no gas).`,
    'Security: Outrun will never ask for seed phrases or transaction signatures here.',
  ].join('\n');
}

export async function handleTelegramUpdate(
  update: TelegramUpdate,
  deps: CommandHandlerDeps,
  signal?: AbortSignal,
): Promise<void> {
  const message = update.message;
  if (message === undefined || typeof message.text !== 'string') return;
  const chatId = String(message.chat.id);
  const text = message.text.trim();
  if (text.length === 0) return;

  // Reject group/supergroup/channel chats so a forwarded bind link can never bind a wallet publicly.
  if (message.chat.type !== 'private') {
    if (text.startsWith('/start')) {
      deps.logger?.info(
        { chatType: message.chat.type, chatHash: hashChatIdForLog(chatId) },
        'ignoring /start in non-private chat',
      );
    }
    return;
  }

  if (!isValidTelegramChatId(chatId)) return;

  const [rawCommand, ...args] = text.split(/\s+/);
  const command = (rawCommand ?? '').split('@')[0]?.toLowerCase() ?? '';
  const nowMs = deps.nowMs ?? (() => Date.now());

  if (command === '/start') {
    const token = args[0]?.trim() ?? '';
    if (token.length === 0) {
      await deps.telegram.sendMessage(chatId, helpMessage(deps.publicWebOrigin), signal);
      return;
    }
    if (!isValidBindToken(token)) {
      await deps.telegram.sendMessage(
        chatId,
        `Invalid binding link. Please generate a fresh link from ${deps.publicWebOrigin}/portfolio.`,
        signal,
      );
      return;
    }
    const outcome = await consumeBindToken(deps.pool, {
      tokenHash: hashBindToken(token),
      chatId,
      maxAddressesPerChat: deps.maxAddressesPerChat,
      nowMs: nowMs(),
    });
    if (outcome.status === 'bound') {
      const lines = [
        `Bound ${shortAddress(outcome.address)} for Outrun key-event notifications.`,
        outcome.replacedPreviousChat
          ? 'Note: this address was previously bound to another Telegram chat and has been moved here.'
          : null,
        '',
        'You will only receive notifications for:',
        '- 24h Liquidity Protection Window opened',
        '- DAO cycle reward nearing claim deadline',
        '- New proposals in DAOs where you hold or delegate voting shares',
        '',
        'Use /list to view bound addresses or /stop to delete all bindings at any time.',
      ].filter((line): line is string => line !== null);
      await deps.telegram.sendMessage(chatId, lines.join('\n'), signal);
      return;
    }
    if (outcome.status === 'expired') {
      await deps.telegram.sendMessage(
        chatId,
        `This binding link has expired (5 min limit). Please start again from ${deps.publicWebOrigin}/portfolio.`,
        signal,
      );
      return;
    }
    if (outcome.status === 'consumed') {
      await deps.telegram.sendMessage(
        chatId,
        `This binding link was already used. Generate a new link from ${deps.publicWebOrigin}/portfolio if needed.`,
        signal,
      );
      return;
    }
    if (outcome.status === 'chat_limit_exceeded') {
      await deps.telegram.sendMessage(
        chatId,
        `This Telegram chat has reached the maximum of ${outcome.maxAddresses} bound addresses. Use /unbind 0x... first.`,
        signal,
      );
      return;
    }
    await deps.telegram.sendMessage(
      chatId,
      `Binding link not recognized. Please start again from ${deps.publicWebOrigin}/portfolio.`,
      signal,
    );
    return;
  }

  if (command === '/list') {
    const addresses = await listAddressesByChat(deps.pool, chatId);
    if (addresses.length === 0) {
      await deps.telegram.sendMessage(
        chatId,
        `No wallet addresses are currently bound.\nBind from ${deps.publicWebOrigin}/portfolio.`,
        signal,
      );
      return;
    }
    const list = addresses.map((addr, idx) => `${idx + 1}. ${checksumEvmAddress(addr)}`).join('\n');
    await deps.telegram.sendMessage(
      chatId,
      `Bound addresses (${addresses.length}/${deps.maxAddressesPerChat}):\n${list}\n\nUse /unbind 0x... or /stop to remove.`,
      signal,
    );
    return;
  }

  if (command === '/unbind') {
    const addr = normalizeEvmAddress(args[0]);
    if (addr === null) {
      await deps.telegram.sendMessage(chatId, 'Usage: /unbind 0xYourAddress', signal);
      return;
    }
    const removed = await unbindAddressByChat(deps.pool, chatId, addr);
    await deps.telegram.sendMessage(
      chatId,
      removed
        ? `Unbound ${shortAddress(addr)}. You will no longer receive notifications for it.`
        : `${shortAddress(addr)} is not bound to this chat.`,
      signal,
    );
    return;
  }

  if (command === '/stop') {
    const removedCount = await deleteAllByChat(deps.pool, chatId);
    await deps.telegram.sendMessage(
      chatId,
      removedCount > 0
        ? `Deleted ${removedCount} bound address(es). All notifications stopped.`
        : 'No active bindings found for this chat.',
      signal,
    );
    return;
  }

  if (command === '/help') {
    await deps.telegram.sendMessage(chatId, helpMessage(deps.publicWebOrigin), signal);
  }
}
