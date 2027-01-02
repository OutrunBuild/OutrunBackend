import type { Pool } from 'pg';
import { beforeAll, describe, expect, it } from 'vitest';

import type { NormalizedAddress } from '../../src/notify/auth.ts';
import { dispatchDueDeliveries } from '../../src/notify/dispatcher.ts';
import { sanitizeVerseSymbol } from '../../src/notify/sanitize.ts';
import {
  filterByDustFloor,
  sanitizeProposalTitle,
  scanDaoProposals,
} from '../../src/notify/scanners/dao-proposals.ts';
import { scanDaoRewardExpiries } from '../../src/notify/scanners/dao-rewards.ts';
import { scanProtectionWindows } from '../../src/notify/scanners/protection-window.ts';
import { enqueueDeliveries, listAddressesByChat } from '../../src/notify/store.ts';
import type { TelegramClient } from '../../src/notify/telegram.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

const NOTIFY_TABLES = [
  'tg_subscriptions',
  'tg_bind_tokens',
  'tg_consumed_nonces',
  'tg_notify_deliveries',
  'tg_notify_cursors',
] as const;

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const describeDb = describe.skipIf(!databaseUrl);

const ADDR_A = '0x1111111111111111111111111111111111111111' as NormalizedAddress;
const ADDR_B = '0x2222222222222222222222222222222222222222' as NormalizedAddress;
const ADDR_UNSUB = '0x3333333333333333333333333333333333333333' as NormalizedAddress;
const GOV = '0x4444444444444444444444444444444444444444' as NormalizedAddress;
const INC = '0x5555555555555555555555555555555555555555' as NormalizedAddress;
const VAULT = '0x6666666666666666666666666666666666666666' as NormalizedAddress;

const NOW_S = 1_800_000_000;
const NOW_MS = NOW_S * 1000;

async function seedSubscription(
  pool: Pool,
  address: NormalizedAddress,
  chatId: string,
  idx: number,
) {
  await pool.query(
    `INSERT INTO tg_subscriptions (address, chat_id, app_domain, chain_id, nonce, deadline, signature, sig_version)
     VALUES ($1, $2, 'outrun.build', 11155111, $3, $4, $5, 1)`,
    [
      address,
      chatId,
      `0x${idx.toString(16).padStart(64, '0')}`,
      NOW_S + 300,
      `0x${'aa'.repeat(65)}`,
    ],
  );
}

describe('proposal sanitization and dust-floor filtering', () => {
  it('strips phishing URLs, markdown links, and formatting from proposal descriptions', () => {
    const dirty =
      '# Claim free airdrop [click here](https://evil.phish/drain) https://scam.xyz/x t.me/fakebot\nSecond line';
    const clean = sanitizeProposalTitle(dirty);
    expect(clean).not.toContain('https://');
    expect(clean).not.toContain('evil.phish');
    expect(clean).not.toContain('t.me');
    expect(clean).toContain('Claim free airdrop click here');
  });

  it('filters dust positions below dustBps of live vault totalSupply', () => {
    const qualified = filterByDustFloor(
      [
        { address: ADDR_A, shares: 1000n }, // 0.1% of 1_000_000
        { address: ADDR_B, shares: 50n }, // 0.005% < 1 bp (0.01% = 100)
      ],
      1_000_000n,
      1,
    );
    expect(qualified).toEqual([ADDR_A]);
  });

  it('neutralizes bare domains, custom schemes, control/BiDi chars and @mentions in titles', () => {
    const clean = sanitizeProposalTitle(
      'Visit evil.com now tg://resolve?domain=x \u202Eevil\u0007 @admin_bot',
    );
    expect(clean).not.toContain('evil.com');
    expect(clean).not.toContain('tg://');
    expect(clean).not.toContain('\u202E');
    expect(clean).not.toContain('\u0007');
    expect(clean).not.toMatch(/@\w/);
    for (const dirty of ['*@evil_bot*', '(@evil_bot)', 'x,@scamchannel', '<@scamchannel>']) {
      expect(sanitizeProposalTitle(dirty)).not.toContain('@');
    }
  });

  it('restricts verse symbols to a strict allowlist and truncates', () => {
    expect(sanitizeVerseSymbol('O<b>S</b>MK', 7n)).toMatch(/^[A-Za-z0-9$_+-]+$/);
    expect(sanitizeVerseSymbol('!!!', 7n)).toBe('Verse #7');
    expect(sanitizeVerseSymbol('A'.repeat(100), 7n).length).toBeLessThanOrEqual(32);
  });

  it('sanitizes on-chain verse symbols before message interpolation', () => {
    const clean = sanitizeVerseSymbol('X\nhttps://evil.io/x', 42n);
    expect(clean).toBe('X');
    expect(clean).not.toContain('evil.io');
    expect(sanitizeVerseSymbol('\nhttps://phish.example', 42n)).toBe('Verse #42');
  });
});

describeDb('high-risk scanners and priority dispatcher', () => {
  const getPool = useDbSuite(NOTIFY_TABLES);
  let pool: Pool;

  beforeAll(() => {
    pool = getPool();
  });

  it('P0 protection-window scanner enqueues t0 and t18h only for unredeemed subscribed depositors', async () => {
    await seedSubscription(pool, ADDR_A, '101', 1);
    await seedSubscription(pool, ADDR_B, '102', 2);

    const verifiedCalls: NormalizedAddress[][] = [];
    const res = await scanProtectionWindows({
      pool,
      chains: [11155111],
      chainNames: { 11155111: 'Ethereum Sepolia' },
      publicWebOrigin: 'https://outrun.build',
      nowMs: () => NOW_MS,
      ports: {
        listUnlockedVerses: async () => [{ chainId: 11155111, verseId: 42n }],
        fetchUnlockedMeta: async () => ({
          unlockedAtSeconds: NOW_S - 19 * 3600, // 19h elapsed -> both t0 and t18h qualify
          symbol: 'OSMK',
        }),
        fetchStandardGenesisDepositors: async () => [ADDR_A, ADDR_B, ADDR_UNSUB],
        verifyUnredeemedPrincipals: async (_chainId, _verseId, addrs) => {
          verifiedCalls.push([...addrs]);
          return [
            { address: ADDR_A, hasUnredeemedNormalPrincipal: true },
            { address: ADDR_B, hasUnredeemedNormalPrincipal: false }, // already redeemed
          ];
        },
      },
    });

    // Reverse intersection: ADDR_UNSUB was never sent to RPC multicall!
    expect(verifiedCalls).toEqual([[ADDR_A, ADDR_B]]);
    expect(res.enqueued).toBe(2); // t0 + t18h for ADDR_A only

    const { rows } = await pool.query<{ dedupe_key: string; priority: number }>(
      `SELECT dedupe_key, priority FROM tg_notify_deliveries ORDER BY dedupe_key`,
    );
    expect(rows).toEqual([
      { dedupe_key: `unlock:11155111:42:101:t0`, priority: 0 },
      { dedupe_key: `unlock:11155111:42:101:t18h`, priority: 0 },
    ]);
  });

  it('groups protection alerts per chat and sanitizes verse symbols', async () => {
    await seedSubscription(pool, ADDR_A, '101', 1);
    await seedSubscription(pool, ADDR_B, '101', 2);

    const res = await scanProtectionWindows({
      pool,
      chains: [11155111],
      chainNames: { 11155111: 'Ethereum Sepolia' },
      publicWebOrigin: 'https://outrun.build',
      nowMs: () => NOW_MS,
      ports: {
        listUnlockedVerses: async () => [{ chainId: 11155111, verseId: 42n }],
        fetchUnlockedMeta: async () => ({
          unlockedAtSeconds: NOW_S - 19 * 3600,
          symbol: 'OSMK\nhttps://evil.io/x',
        }),
        fetchStandardGenesisDepositors: async () => [ADDR_A, ADDR_B],
        verifyUnredeemedPrincipals: async () => [
          { address: ADDR_A, hasUnredeemedNormalPrincipal: true },
          { address: ADDR_B, hasUnredeemedNormalPrincipal: true },
        ],
      },
    });

    // Both addresses belong to chat 101 -> one t0 and one t18h per chat, not per address.
    expect(res.enqueued).toBe(2);
    const { rows } = await pool.query<{
      dedupe_key: string;
      message_text: string;
      addresses: string[] | null;
    }>(`SELECT dedupe_key, message_text, addresses FROM tg_notify_deliveries ORDER BY dedupe_key`);
    expect(rows.map((r) => r.dedupe_key)).toEqual([
      `unlock:11155111:42:101:t0`,
      `unlock:11155111:42:101:t18h`,
    ]);
    for (const row of rows) {
      expect(row.message_text).not.toContain('evil.io');
      expect(row.message_text).toContain('OSMK');
      expect(row.addresses).toEqual([ADDR_A, ADDR_B]);
    }
  });

  it('P1 dao-rewards scanner verifies live on-chain claimable rewards and ignores zero-reward voters', async () => {
    await seedSubscription(pool, ADDR_A, '101', 1);
    await seedSubscription(pool, ADDR_B, '102', 2);

    const res = await scanDaoRewardExpiries({
      pool,
      chains: [11155111],
      chainNames: { 11155111: 'Ethereum Sepolia' },
      publicWebOrigin: 'https://outrun.build',
      nowMs: () => NOW_MS,
      ports: {
        fetchExpiringCycles: async () => [
          {
            chainId: 11155111,
            incentivizer: INC,
            cycleId: 3n,
            startTime: NOW_S - 89 * 86_400,
            endTime: NOW_S + 12 * 3600, // < 24h -> both 7d and 24h tiers
          },
        ],
        fetchCycleContext: async () => ({
          verseId: 42n,
          governor: GOV,
          symbol: 'OSMK',
          prevStartTime: NOW_S - 180 * 86_400,
          prevEndTime: NOW_S - 90 * 86_400,
        }),
        fetchCandidateVoters: async () => [ADDR_A, ADDR_B, ADDR_UNSUB],
        verifyClaimableRewards: async (_chainId, _inc, addrs) => {
          expect(addrs).toEqual([ADDR_A, ADDR_B]);
          return [ADDR_A]; // ADDR_B already claimed or voted in another cycle
        },
      },
    });

    expect(res.enqueued).toBe(2);
    const { rows } = await pool.query<{ dedupe_key: string; priority: number }>(
      `SELECT dedupe_key, priority FROM tg_notify_deliveries ORDER BY dedupe_key`,
    );
    expect(rows).toEqual([
      { dedupe_key: `cycle:11155111:${INC}:2:101:24h`, priority: 1 },
      { dedupe_key: `cycle:11155111:${INC}:2:101:7d`, priority: 1 },
    ]);
  });

  it('P1 dao-rewards groups tier deliveries per chat when multiple addresses qualify', async () => {
    await seedSubscription(pool, ADDR_A, '101', 1);
    await seedSubscription(pool, ADDR_B, '101', 2);
    const res = await scanDaoRewardExpiries({
      pool,
      chains: [11155111],
      chainNames: { 11155111: 'Ethereum Sepolia' },
      publicWebOrigin: 'https://outrun.build',
      nowMs: () => NOW_MS,
      ports: {
        fetchExpiringCycles: async () => [
          {
            chainId: 11155111,
            incentivizer: INC,
            cycleId: 3n,
            startTime: NOW_S - 89 * 86_400,
            endTime: NOW_S + 12 * 3600,
          },
        ],
        fetchCycleContext: async () => ({
          verseId: 42n,
          governor: GOV,
          symbol: 'OSMK',
          prevStartTime: NOW_S - 180 * 86_400,
          prevEndTime: NOW_S - 90 * 86_400,
        }),
        fetchCandidateVoters: async () => [ADDR_A, ADDR_B],
        verifyClaimableRewards: async () => [ADDR_A, ADDR_B],
      },
    });
    expect(res.enqueued).toBe(2);
    const { rows } = await pool.query<{ dedupe_key: string; addresses: string[] | null }>(
      `SELECT dedupe_key, addresses FROM tg_notify_deliveries ORDER BY dedupe_key`,
    );
    expect(rows).toEqual([
      {
        dedupe_key: `cycle:11155111:${INC}:2:101:24h`,
        addresses: [ADDR_A, ADDR_B],
      },
      {
        dedupe_key: `cycle:11155111:${INC}:2:101:7d`,
        addresses: [ADDR_A, ADDR_B],
      },
    ]);
  });

  it('P1 dao-rewards scanner ignores cycles whose endTime already passed', async () => {
    await seedSubscription(pool, ADDR_A, '101', 1);
    let fetched = false;
    const res = await scanDaoRewardExpiries({
      pool,
      chains: [11155111],
      chainNames: { 11155111: 'Ethereum Sepolia' },
      publicWebOrigin: 'https://outrun.build',
      nowMs: () => NOW_MS,
      ports: {
        fetchExpiringCycles: async () => [
          {
            chainId: 11155111,
            incentivizer: INC,
            cycleId: 3n,
            startTime: NOW_S - 89 * 86_400,
            endTime: NOW_S - 3600,
          },
        ],
        fetchCycleContext: async () => {
          fetched = true;
          return {
            verseId: 42n,
            governor: GOV,
            symbol: 'OSMK',
            prevStartTime: NOW_S - 180 * 86_400,
            prevEndTime: NOW_S - 90 * 86_400,
          };
        },
        fetchCandidateVoters: async () => [ADDR_A],
        verifyClaimableRewards: async () => [ADDR_A],
      },
    });
    expect(res.enqueued).toBe(0);
    expect(fetched).toBe(false);
    const { rows } = await pool.query(`SELECT 1 FROM tg_notify_deliveries`);
    expect(rows).toHaveLength(0);
  });

  it('P2 dao-proposals scanner enforces dust floor, per-DAO 24h cap (3), and phishing sanitization', async () => {
    await seedSubscription(pool, ADDR_A, '101', 1);
    await seedSubscription(pool, ADDR_B, '102', 2);

    const proposals = [1n, 2n, 3n, 4n].map((pid) => ({
      id: `11155111-${GOV}-${pid.toString()}`,
      chainId: 11155111,
      governor: GOV,
      proposalId: pid,
      description: `# Proposal ${pid.toString()} https://phish.evil/claim`,
      voteEnd: NOW_S + 86_400,
      blockTimestamp: NOW_S - 60 + Number(pid),
    }));

    const res = await scanDaoProposals({
      pool,
      chains: [11155111],
      chainNames: { 11155111: 'Ethereum Sepolia' },
      publicWebOrigin: 'https://outrun.build',
      dustBps: 1,
      dailyCapPerDao: 3,
      nowMs: () => NOW_MS,
      ports: {
        fetchNewProposals: async () => proposals,
        fetchDaoContext: async () => ({ verseId: 42n, symbol: 'OSMK', yieldVault: VAULT }),
        fetchVaultMembers: async () => [
          { address: ADDR_A, shares: 5_000n },
          { address: ADDR_B, shares: 1n }, // dust (< 1 bp of 1_000_000)
        ],
        readVaultTotalSupply: async () => 1_000_000n,
      },
    });

    // 3 individual alerts + 1 capped summary alert for ADDR_A; 0 for dust ADDR_B
    expect(res.enqueued).toBe(4);
    const { rows } = await pool.query<{ dedupe_key: string; message_text: string }>(
      `SELECT dedupe_key, message_text FROM tg_notify_deliveries ORDER BY created_at ASC, dedupe_key ASC`,
    );
    expect(rows.some((r) => r.dedupe_key.startsWith(`proposal-cap:11155111:${GOV}:`))).toBe(true);
    for (const row of rows) {
      expect(row.message_text).not.toContain('phish.evil');
      expect(row.message_text).toContain(
        'https://outrun.build/memeverse/42?tab=dao&chain=11155111',
      );
    }
  });

  it('P2 dao-proposals scanner advances a keyset cursor so boundary proposals are never re-processed', async () => {
    await seedSubscription(pool, ADDR_A, '101', 1);
    const proposals = [1n, 2n, 3n, 4n].map((pid) => ({
      id: `11155111-${GOV}-${pid.toString()}`,
      chainId: 11155111,
      governor: GOV,
      proposalId: pid,
      description: `Proposal ${pid.toString()}`,
      voteEnd: NOW_S + 86_400,
      blockTimestamp: NOW_S - 60,
    }));
    const ports = {
      fetchNewProposals: async () => proposals,
      fetchDaoContext: async () => ({ verseId: 42n, symbol: 'OSMK', yieldVault: VAULT }),
      fetchVaultMembers: async () => [{ address: ADDR_A, shares: 5_000n }],
      readVaultTotalSupply: async () => 1_000_000n,
    };
    const first = await scanDaoProposals({
      pool,
      chains: [11155111],
      chainNames: { 11155111: 'Ethereum Sepolia' },
      publicWebOrigin: 'https://outrun.build',
      dustBps: 1,
      dailyCapPerDao: 3,
      nowMs: () => NOW_MS,
      ports,
    });
    expect(first.enqueued).toBe(4);

    const second = await scanDaoProposals({
      pool,
      chains: [11155111],
      chainNames: { 11155111: 'Ethereum Sepolia' },
      publicWebOrigin: 'https://outrun.build',
      dustBps: 1,
      dailyCapPerDao: 3,
      nowMs: () => NOW_MS,
      ports,
    });
    expect(second.enqueued).toBe(0);
    const { rows } = await pool.query<{ count: string }>(
      `SELECT count(*)::text AS count FROM tg_notify_deliveries WHERE dedupe_key LIKE 'proposal-cap:%'`,
    );
    expect(rows[0]?.count).toBe('1');
  });

  it('P2 dao-proposals scanner stops at a failed proposal without advancing the cursor past it', async () => {
    await seedSubscription(pool, ADDR_A, '101', 1);
    const proposals = [1n, 2n].map((pid) => ({
      id: `11155111-${GOV}-${pid.toString()}`,
      chainId: 11155111,
      governor: GOV,
      proposalId: pid,
      description: `Proposal ${pid.toString()}`,
      voteEnd: NOW_S + 86_400,
      blockTimestamp: NOW_S - 60 + Number(pid),
    }));
    let failOnce = true;
    const ports = {
      fetchNewProposals: async () => proposals,
      fetchDaoContext: async () => ({ verseId: 42n, symbol: 'OSMK', yieldVault: VAULT }),
      fetchVaultMembers: async () => [{ address: ADDR_A, shares: 5_000n }],
      readVaultTotalSupply: async () => {
        if (failOnce) {
          failOnce = false;
          throw new Error('rpc timeout');
        }
        return 1_000_000n;
      },
    };
    const failed = await scanDaoProposals({
      pool,
      chains: [11155111],
      chainNames: { 11155111: 'Ethereum Sepolia' },
      publicWebOrigin: 'https://outrun.build',
      dustBps: 1,
      dailyCapPerDao: 3,
      nowMs: () => NOW_MS,
      ports,
    });
    expect(failed.enqueued).toBe(0);

    const retried = await scanDaoProposals({
      pool,
      chains: [11155111],
      chainNames: { 11155111: 'Ethereum Sepolia' },
      publicWebOrigin: 'https://outrun.build',
      dustBps: 1,
      dailyCapPerDao: 3,
      nowMs: () => NOW_MS,
      ports,
    });
    expect(retried.enqueued).toBe(2);
  });

  it('P2 dao-proposals scanner still picks up a same-second proposal indexed after the cursor advanced', async () => {
    await seedSubscription(pool, ADDR_A, '101', 1);
    const mk = (pid: bigint) => ({
      id: `11155111-${GOV}-${pid.toString()}`,
      chainId: 11155111,
      governor: GOV,
      proposalId: pid,
      description: `Proposal ${pid.toString()}`,
      voteEnd: NOW_S + 86_400,
      blockTimestamp: NOW_S - 60,
    });
    let visible = [mk(10n)];
    const ports = {
      // Mirrors the subgraph `blockTimestamp_gte` fetch: everything at/after sinceTs.
      fetchNewProposals: async (_c: number, sinceTs: number) =>
        visible.filter((p) => p.blockTimestamp >= sinceTs),
      fetchDaoContext: async () => ({ verseId: 42n, symbol: 'OSMK', yieldVault: VAULT }),
      fetchVaultMembers: async () => [{ address: ADDR_A, shares: 5_000n }],
      readVaultTotalSupply: async () => 1_000_000n,
    };
    const run = () =>
      scanDaoProposals({
        pool,
        chains: [11155111],
        chainNames: { 11155111: 'Ethereum Sepolia' },
        publicWebOrigin: 'https://outrun.build',
        dustBps: 1,
        dailyCapPerDao: 10,
        nowMs: () => NOW_MS,
        ports,
      });
    expect((await run()).enqueued).toBe(1);
    // A smaller-sorting id lands in the same second after the first scan.
    visible = [mk(10n), mk(9n)];
    expect((await run()).enqueued).toBe(1);
    expect((await run()).enqueued).toBe(0);
  });

  it('P0 protection-window scanner isolates a failing chain from healthy chains', async () => {
    await seedSubscription(pool, ADDR_A, '101', 1);
    const res = await scanProtectionWindows({
      pool,
      chains: [1, 11155111],
      chainNames: { 11155111: 'Ethereum Sepolia' },
      publicWebOrigin: 'https://outrun.build',
      nowMs: () => NOW_MS,
      ports: {
        listUnlockedVerses: async (chainId) => {
          if (chainId === 1) throw new Error('subgraph down');
          return [{ chainId, verseId: 42n }];
        },
        fetchUnlockedMeta: async () => ({ unlockedAtSeconds: NOW_S - 3600, symbol: 'OSMK' }),
        fetchStandardGenesisDepositors: async () => [ADDR_A],
        verifyUnredeemedPrincipals: async () => [
          { address: ADDR_A, hasUnredeemedNormalPrincipal: true },
        ],
      },
    });
    expect(res.versesChecked).toBe(1);
    expect(res.enqueued).toBe(1);
  });

  it('dispatcher skips the remaining queued items of a chat after a 403 in the same batch', async () => {
    await seedSubscription(pool, ADDR_B, '102', 2);
    await enqueueDeliveries(pool, [
      { dedupeKey: 'blk-first', priority: 0, chatId: '102', messageText: 'first' },
      { dedupeKey: 'blk-second', priority: 1, chatId: '102', messageText: 'second' },
    ]);
    const sent: string[] = [];
    const telegram: TelegramClient = {
      getUpdates: async () => [],
      sendMessage: async (_chatId, text) => {
        sent.push(text);
        return { ok: false, kind: 'blocked' };
      },
    };
    await dispatchDueDeliveries({ pool, telegram, paceMs: 0, nowMs: () => NOW_MS });
    expect(sent).toEqual(['first']);
    const { rows } = await pool.query<{ status: string; chat_id: string | null }>(
      `SELECT status, chat_id FROM tg_notify_deliveries WHERE dedupe_key LIKE 'blk-%'`,
    );
    expect(rows.every((r) => r.status === 'dropped' && r.chat_id === null)).toBe(true);
  });

  it('dispatcher prioritizes P0 over P2, handles 429 retry_after, and purges chat on 403', async () => {
    await seedSubscription(pool, ADDR_A, '101', 1);
    await seedSubscription(pool, ADDR_B, '102', 2);

    await enqueueDeliveries(pool, [
      { dedupeKey: 'p2-first', priority: 2, chatId: '101', messageText: 'proposal' },
      { dedupeKey: 'p0-urgent', priority: 0, chatId: '101', messageText: 'protection' },
      { dedupeKey: 'p1-blocked', priority: 1, chatId: '102', messageText: 'reward' },
    ]);

    const order: string[] = [];
    const telegram: TelegramClient = {
      getUpdates: async () => [],
      sendMessage: async (chatId, text) => {
        order.push(`${chatId}:${text}`);
        if (chatId === '102') return { ok: false, kind: 'blocked' };
        if (text === 'proposal') return { ok: false, kind: 'rate_limited', retryAfterSeconds: 45 };
        return { ok: true };
      },
    };

    const outcome = await dispatchDueDeliveries({
      pool,
      telegram,
      paceMs: 0,
      nowMs: () => NOW_MS,
    });

    // Strict priority order: P0 -> P1 -> P2
    expect(order).toEqual(['101:protection', '102:reward', '101:proposal']);
    expect(outcome).toEqual({
      attempted: 3,
      sent: 1,
      retried: 1,
      dropped: 1,
      rateLimited: true,
    });

    // Chat 102 was purged after 403 blocked
    expect(await listAddressesByChat(pool, '102')).toEqual([]);
    expect(await listAddressesByChat(pool, '101')).toEqual([ADDR_A]);
  });
});
