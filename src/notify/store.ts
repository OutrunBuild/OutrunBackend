import { DatabaseError, type Pool, type PoolClient } from 'pg';

import { NOTIFY_MAX_ADDRESSES_PER_CHAT, type NotifyProof, type NormalizedAddress } from './auth.ts';
import { NotifyError } from './errors.ts';

export type NotifyPriority = 0 | 1 | 2;

export interface SubscriptionMatch {
  address: NormalizedAddress;
  chatId: string;
}

export interface PendingDeliveryRow {
  dedupeKey: string;
  priority: NotifyPriority;
  chatId: string;
  messageText: string;
  attempts: number;
}

export type ConsumeBindTokenOutcome =
  | { status: 'bound'; address: NormalizedAddress; replacedPreviousChat: boolean }
  | { status: 'invalid' }
  | { status: 'expired' }
  | { status: 'consumed' }
  | { status: 'chat_limit_exceeded'; maxAddresses: number };

const CHAT_ID_RE = /^[1-9][0-9]{0,20}$/;

export function isValidTelegramChatId(chatId: string): boolean {
  return CHAT_ID_RE.test(chatId);
}

function isUniqueViolation(error: unknown): boolean {
  return error instanceof DatabaseError && error.code === '23505';
}

async function consumeNonce(
  client: PoolClient,
  proof: NotifyProof,
  expiresAt: Date,
): Promise<void> {
  try {
    await client.query(
      `INSERT INTO tg_consumed_nonces (nonce, action, account, expires_at)
       VALUES ($1, $2, $3, $4)`,
      [proof.nonce, proof.action, proof.account, expiresAt.toISOString()],
    );
  } catch (error) {
    if (isUniqueViolation(error)) {
      throw new NotifyError('NONCE_REUSED', 'signature nonce has already been used');
    }
    throw error;
  }
}

export async function isAddressBound(pool: Pool, address: NormalizedAddress): Promise<boolean> {
  const result = await pool.query<{ exists: boolean }>(
    `SELECT EXISTS (SELECT 1 FROM tg_subscriptions WHERE address = $1) AS exists`,
    [address],
  );
  return result.rows[0]?.exists === true;
}

export async function issueBindToken(
  pool: Pool,
  params: {
    proof: NotifyProof;
    tokenHash: string;
    ttlSeconds: number;
    nowMs?: number | undefined;
  },
): Promise<{ expiresAt: string }> {
  const nowMs = params.nowMs ?? Date.now();
  const tokenExpiresAt = new Date(nowMs + params.ttlSeconds * 1000);
  const nonceExpiresAt = new Date(Math.max(params.proof.deadline * 1000, tokenExpiresAt.getTime()));

  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await consumeNonce(client, params.proof, nonceExpiresAt);
    await client.query(
      `INSERT INTO tg_bind_tokens (
         token_hash, address, app_domain, chain_id, nonce, deadline, signature, sig_version, expires_at
       )
       VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8)`,
      [
        params.tokenHash,
        params.proof.account,
        params.proof.appDomain,
        params.proof.chainId,
        params.proof.nonce,
        params.proof.deadline,
        params.proof.signature,
        tokenExpiresAt.toISOString(),
      ],
    );
    await client.query('COMMIT');
    return { expiresAt: tokenExpiresAt.toISOString() };
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

export async function scrubAddressDeliveries(
  client: PoolClient,
  address: NormalizedAddress,
  chatId: string | null = null,
): Promise<void> {
  await client.query(
    `UPDATE tg_notify_deliveries
     SET addresses = CASE
           WHEN cardinality(array_remove(addresses, $1::text)) = 0 THEN NULL
           ELSE array_remove(addresses, $1::text)
         END,
         status = CASE
           WHEN cardinality(array_remove(addresses, $1::text)) = 0 THEN 'dropped'
           ELSE status
         END,
         chat_id = CASE
           WHEN cardinality(array_remove(addresses, $1::text)) = 0 THEN NULL
           ELSE chat_id
         END,
         message_text = CASE
           WHEN cardinality(array_remove(addresses, $1::text)) = 0 THEN NULL
           ELSE message_text
         END,
         last_error = CASE
           WHEN cardinality(array_remove(addresses, $1::text)) = 0 THEN 'address_removed'
           ELSE last_error
         END
     WHERE status IN ('pending', 'failed')
       AND addresses IS NOT NULL
       AND $1::text = ANY(addresses)
       AND ($2::text IS NULL OR chat_id = $2::text)`,
    [address, chatId],
  );
}

export async function unbindAddressWithProof(
  pool: Pool,
  proof: NotifyProof,
  nowMs: number = Date.now(),
): Promise<{ removed: boolean }> {
  const nonceExpiresAt = new Date(Math.max(proof.deadline * 1000, nowMs + 600_000));
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await consumeNonce(client, proof, nonceExpiresAt);
    // Lock token rows before subscription rows (same order as consumeBindToken) to avoid deadlocks.
    await client.query(`DELETE FROM tg_bind_tokens WHERE address = $1 AND consumed_at IS NULL`, [
      proof.account,
    ]);
    const delSub = await client.query(`DELETE FROM tg_subscriptions WHERE address = $1`, [
      proof.account,
    ]);
    await scrubAddressDeliveries(client, proof.account, null);
    await client.query('COMMIT');
    return { removed: (delSub.rowCount ?? 0) > 0 };
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

interface RawBindTokenRow {
  address: string;
  app_domain: string;
  chain_id: number;
  nonce: string;
  deadline: string;
  signature: string;
  expires_at: Date;
  consumed_at: Date | null;
}

export async function consumeBindToken(
  pool: Pool,
  params: {
    tokenHash: string;
    chatId: string;
    maxAddressesPerChat?: number | undefined;
    nowMs?: number | undefined;
  },
): Promise<ConsumeBindTokenOutcome> {
  if (!isValidTelegramChatId(params.chatId)) {
    return { status: 'invalid' };
  }
  const maxAddresses = params.maxAddressesPerChat ?? NOTIFY_MAX_ADDRESSES_PER_CHAT;
  const now = new Date(params.nowMs ?? Date.now());
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    // Serialize per-chat cardinality checks so concurrent /start messages cannot exceed the cap.
    await client.query(`SELECT pg_advisory_xact_lock(hashtext($1))`, [`tg_chat:${params.chatId}`]);

    const tokenRes = await client.query<RawBindTokenRow>(
      `SELECT address, app_domain, chain_id, nonce, deadline::text AS deadline, signature,
              expires_at, consumed_at
       FROM tg_bind_tokens
       WHERE token_hash = $1
       FOR UPDATE`,
      [params.tokenHash],
    );
    const row = tokenRes.rows[0];
    if (row === undefined) {
      await client.query('ROLLBACK');
      return { status: 'invalid' };
    }
    if (row.consumed_at !== null) {
      await client.query('ROLLBACK');
      return { status: 'consumed' };
    }
    if (row.expires_at.getTime() <= now.getTime()) {
      await client.query('ROLLBACK');
      return { status: 'expired' };
    }

    const address = row.address.toLowerCase() as NormalizedAddress;

    const existingSub = await client.query<{ chat_id: string }>(
      `SELECT chat_id FROM tg_subscriptions WHERE address = $1 FOR UPDATE`,
      [address],
    );
    const previousChatId = existingSub.rows[0]?.chat_id ?? null;
    const alreadyOwnedBySameChat = previousChatId === params.chatId;

    if (!alreadyOwnedBySameChat) {
      const countRes = await client.query<{ count: string }>(
        `SELECT count(*)::text AS count FROM tg_subscriptions WHERE chat_id = $1`,
        [params.chatId],
      );
      const currentCount = Number(countRes.rows[0]?.count ?? '0');
      if (currentCount >= maxAddresses) {
        await client.query('ROLLBACK');
        return { status: 'chat_limit_exceeded', maxAddresses };
      }
    }

    await client.query(`UPDATE tg_bind_tokens SET consumed_at = $2 WHERE token_hash = $1`, [
      params.tokenHash,
      now.toISOString(),
    ]);

    await client.query(
      `INSERT INTO tg_subscriptions (
         address, chat_id, app_domain, chain_id, nonce, deadline, signature, sig_version, created_at, updated_at
       )
       VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8, $8)
       ON CONFLICT (address) DO UPDATE SET
         chat_id = EXCLUDED.chat_id,
         app_domain = EXCLUDED.app_domain,
         chain_id = EXCLUDED.chain_id,
         nonce = EXCLUDED.nonce,
         deadline = EXCLUDED.deadline,
         signature = EXCLUDED.signature,
         updated_at = EXCLUDED.updated_at`,
      [
        address,
        params.chatId,
        row.app_domain,
        row.chain_id,
        row.nonce,
        row.deadline,
        row.signature,
        now.toISOString(),
      ],
    );
    if (previousChatId !== null && previousChatId !== params.chatId) {
      await scrubAddressDeliveries(client, address, previousChatId);
    }

    await client.query('COMMIT');
    return {
      status: 'bound',
      address,
      replacedPreviousChat: previousChatId !== null && previousChatId !== params.chatId,
    };
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

export async function listAddressesByChat(
  pool: Pool,
  chatId: string,
): Promise<NormalizedAddress[]> {
  if (!isValidTelegramChatId(chatId)) return [];
  const result = await pool.query<{ address: string }>(
    `SELECT address FROM tg_subscriptions WHERE chat_id = $1 ORDER BY created_at ASC, address ASC`,
    [chatId],
  );
  return result.rows.map((row) => row.address.toLowerCase() as NormalizedAddress);
}

export async function unbindAddressByChat(
  pool: Pool,
  chatId: string,
  address: NormalizedAddress,
): Promise<boolean> {
  if (!isValidTelegramChatId(chatId)) return false;
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await client.query(
      `DELETE FROM tg_subscriptions WHERE chat_id = $1 AND address = $2`,
      [chatId, address],
    );
    const removed = (result.rowCount ?? 0) > 0;
    if (removed) await scrubAddressDeliveries(client, address, chatId);
    await client.query('COMMIT');
    return removed;
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

export async function deleteAllByChat(pool: Pool, chatId: string): Promise<number> {
  if (!isValidTelegramChatId(chatId)) return 0;
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await client.query(`DELETE FROM tg_subscriptions WHERE chat_id = $1`, [chatId]);
    // Scrub any unsent pending messages for this chat in the same transaction.
    await client.query(
      `UPDATE tg_notify_deliveries
       SET status = 'dropped', chat_id = NULL, message_text = NULL, addresses = NULL,
           last_error = 'chat_removed'
       WHERE chat_id = $1 AND status IN ('pending', 'failed')`,
      [chatId],
    );
    await client.query('COMMIT');
    return result.rowCount ?? 0;
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

export async function intersectSubscribedAddresses(
  pool: Pool,
  candidateAddresses: readonly NormalizedAddress[],
): Promise<SubscriptionMatch[]> {
  if (candidateAddresses.length === 0) return [];
  const unique = [...new Set(candidateAddresses.map((addr) => addr.toLowerCase()))];
  const result = await pool.query<{ address: string; chat_id: string }>(
    `SELECT address, chat_id
     FROM tg_subscriptions
     WHERE address = ANY($1::text[])
     ORDER BY address ASC`,
    [unique],
  );
  return result.rows.map((row) => ({
    address: row.address.toLowerCase() as NormalizedAddress,
    chatId: row.chat_id,
  }));
}

export async function enqueueDeliveries(
  pool: Pool,
  items: ReadonlyArray<{
    dedupeKey: string;
    priority: NotifyPriority;
    chatId: string;
    messageText: string;
    addresses?: readonly NormalizedAddress[] | undefined;
  }>,
  nowMs?: number,
): Promise<number> {
  if (items.length === 0) return 0;
  const rows: Array<{
    k: string;
    p: number;
    c: string;
    m: string;
    a: string[] | null;
  }> = [];
  for (const item of items) {
    if (!isValidTelegramChatId(item.chatId)) continue;
    const addresses =
      item.addresses !== undefined && item.addresses.length > 0
        ? [...new Set(item.addresses.map((addr) => addr.toLowerCase()))]
        : null;
    rows.push({
      k: item.dedupeKey,
      p: item.priority,
      c: item.chatId,
      m: item.messageText,
      a: addresses,
    });
  }
  if (rows.length === 0) return 0;
  const nowIso = new Date(nowMs ?? Date.now()).toISOString();
  const result = await pool.query(
    `INSERT INTO tg_notify_deliveries (dedupe_key, priority, chat_id, message_text, addresses, status, next_attempt_at, created_at)
     SELECT k, p, c, m,
            CASE WHEN a IS NULL OR jsonb_typeof(a) <> 'array' THEN NULL
                 ELSE ARRAY(SELECT jsonb_array_elements_text(a)) END,
            'pending', $2::timestamptz, $2::timestamptz
     FROM jsonb_to_recordset($1::jsonb) AS t(k text, p smallint, c text, m text, a jsonb)
     ON CONFLICT (dedupe_key) DO NOTHING`,
    [JSON.stringify(rows), nowIso],
  );
  return result.rowCount ?? 0;
}

export async function takeDueDeliveries(
  pool: Pool,
  limit: number,
  maxAttempts: number,
  nowMs: number = Date.now(),
): Promise<PendingDeliveryRow[]> {
  const result = await pool.query<{
    dedupe_key: string;
    priority: number;
    chat_id: string;
    message_text: string;
    attempts: number;
  }>(
    `SELECT dedupe_key, priority, chat_id, message_text, attempts
     FROM tg_notify_deliveries
     WHERE status IN ('pending', 'failed')
       AND attempts < $1
       AND next_attempt_at <= $2
       AND chat_id IS NOT NULL
       AND message_text IS NOT NULL
     ORDER BY priority ASC, next_attempt_at ASC, created_at ASC
     LIMIT $3`,
    [maxAttempts, new Date(nowMs).toISOString(), limit],
  );
  return result.rows.map((row) => ({
    dedupeKey: row.dedupe_key,
    priority: row.priority as NotifyPriority,
    chatId: row.chat_id,
    messageText: row.message_text,
    attempts: row.attempts,
  }));
}

export async function markDeliverySent(
  pool: Pool,
  dedupeKey: string,
  nowMs: number = Date.now(),
): Promise<void> {
  // Scrub PII (chat_id + message_text) once delivered; dedupe_key remains for idempotency.
  await pool.query(
    `UPDATE tg_notify_deliveries
     SET status = 'sent',
         attempts = attempts + 1,
         sent_at = $2,
         chat_id = NULL,
         message_text = NULL,
         addresses = NULL,
         last_error = NULL
     WHERE dedupe_key = $1
       AND status IN ('pending', 'failed')`,
    [dedupeKey, new Date(nowMs).toISOString()],
  );
}

export async function markDeliveryRetry(
  pool: Pool,
  dedupeKey: string,
  errorText: string,
  nextAttemptAtMs: number,
  maxAttempts: number,
): Promise<void> {
  await pool.query(
    `UPDATE tg_notify_deliveries
     SET attempts = attempts + 1,
         status = CASE WHEN attempts + 1 >= $4 THEN 'dropped' ELSE 'failed' END,
         next_attempt_at = $3,
         last_error = left($2, 500),
         chat_id = CASE WHEN attempts + 1 >= $4 THEN NULL ELSE chat_id END,
         message_text = CASE WHEN attempts + 1 >= $4 THEN NULL ELSE message_text END,
         addresses = CASE WHEN attempts + 1 >= $4 THEN NULL ELSE addresses END
     WHERE dedupe_key = $1
       AND status IN ('pending', 'failed')`,
    [dedupeKey, errorText, new Date(nextAttemptAtMs).toISOString(), maxAttempts],
  );
}

export async function markDeliveryDropped(
  pool: Pool,
  dedupeKey: string,
  reason: string,
): Promise<void> {
  await pool.query(
    `UPDATE tg_notify_deliveries
     SET status = 'dropped',
         attempts = attempts + 1,
         chat_id = NULL,
         message_text = NULL,
         addresses = NULL,
         last_error = left($2, 500)
     WHERE dedupe_key = $1
       AND status IN ('pending', 'failed')`,
    [dedupeKey, reason],
  );
}

export async function countRecentDaoProposalNotifications(
  pool: Pool,
  chainId: number,
  governor: NormalizedAddress,
  sinceMs: number,
): Promise<number> {
  const prefix = `proposal:${chainId}:${governor}:`;
  const result = await pool.query<{ count: string }>(
    `SELECT count(DISTINCT split_part(dedupe_key, ':', 4))::text AS count
     FROM tg_notify_deliveries
     WHERE dedupe_key LIKE $1
       AND created_at >= $2`,
    [`${prefix}%`, new Date(sinceMs).toISOString()],
  );
  return Number(result.rows[0]?.count ?? '0');
}

export async function hasDaoProposalNotification(
  pool: Pool,
  chainId: number,
  governor: NormalizedAddress,
  proposalId: bigint,
): Promise<boolean> {
  const prefix = `proposal:${chainId}:${governor}:${proposalId.toString()}:`;
  const result = await pool.query<{ exists: boolean }>(
    `SELECT EXISTS (
       SELECT 1 FROM tg_notify_deliveries
       WHERE starts_with(dedupe_key, $1)
     ) AS exists`,
    [prefix],
  );
  return result.rows[0]?.exists === true;
}

export async function readCursor(pool: Pool, key: string): Promise<string | null> {
  const result = await pool.query<{ cursor_value: string }>(
    `SELECT cursor_value FROM tg_notify_cursors WHERE cursor_key = $1`,
    [key],
  );
  return result.rows[0]?.cursor_value ?? null;
}

export async function writeCursor(
  pool: Pool,
  key: string,
  value: string,
  nowMs: number = Date.now(),
): Promise<void> {
  await pool.query(
    `INSERT INTO tg_notify_cursors (cursor_key, cursor_value, updated_at)
     VALUES ($1, $2, $3)
     ON CONFLICT (cursor_key) DO UPDATE SET
       cursor_value = EXCLUDED.cursor_value,
       updated_at = EXCLUDED.updated_at`,
    [key, value, new Date(nowMs).toISOString()],
  );
}

export async function purgeExpiredEphemeralRecords(
  pool: Pool,
  nowMs: number = Date.now(),
): Promise<{ tokens: number; nonces: number }> {
  const cutoff = new Date(nowMs - 3_600_000).toISOString();
  const [tokensRes, noncesRes] = await Promise.all([
    pool.query(`DELETE FROM tg_bind_tokens WHERE expires_at < $1`, [cutoff]),
    pool.query(`DELETE FROM tg_consumed_nonces WHERE expires_at < $1`, [cutoff]),
  ]);
  return {
    tokens: tokensRes.rowCount ?? 0,
    nonces: noncesRes.rowCount ?? 0,
  };
}
