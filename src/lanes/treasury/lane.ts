// Treasury lane: treasury is verse-level data, so it lives in verse_totals
// (one row per verse) instead of being copied onto every landed-chain row of
// verse_metrics. The revaluation pass is SQL-only — it revalues the balances
// already stored in verse_totals at the current price snapshot with ZERO RPC —
// while syncBalances is the single RPC surface (one multicall per verse against
// the whitelisted tokens held by that verse's governor). Each statement touches
// exactly one row per verse.
//
// The pass is a rolling window, not a full-table scan: each round reads a
// contiguous verse_id range after a persisted cursor, sized as
// budget-per-second × round-seconds with budget = ceil(rows / targetCycle).
// One full cycle therefore covers every verse once at a constant rate, whatever
// the table size; the cursor lives in the lane's heartbeat note. Rounds larger
// than TREASURY_MAX_WINDOW_ROWS run as committed sub-batches, so no single
// statement's cost grows with the table.
//
// treasury_assets stores base-unit integer strings, e.g. {"USDC":"123"}.
// USD math is BigInt end to end; no value passes through Number.
import type { Address } from 'viem';

import { recordTreasurySummary } from '../../health/records.ts';
import {
  queryLongWithRetry as queryLongOnce,
  queryWithRetry as query,
  readDatabaseNowPrecise as readDatabaseNow,
} from '../../db.ts';
import type { DirtyRef } from '../../ingest/dirty.ts';
import { emptyTreasuryEventCursors } from '../../ingest/graph.ts';
import { logger as defaultLogger } from '../../logger.ts';
import {
  createTreasuryPriceResolver,
  formatUsdMicros,
  parseTreasuryAssets,
  treasuryUsdMicros,
  type TreasuryAssetSpec,
  type TreasurySymbol,
} from '../../metrics/treasury-assets.ts';

import {
  DEFAULT_REVALUE_THRESHOLD_BPS,
  DEFAULT_TARGET_CYCLE_SECONDS,
  DEFAULT_TREASURY_INTERVAL_MS,
  TREASURY_MAX_WINDOW_ROWS,
} from './constants.ts';
import {
  EMPTY_NOTE,
  errorMessage,
  landedChains,
  parseUnpricedAssets,
  pricesJson,
  readEventCursor,
  readLaneNote,
  whitelistJson,
  writeEventCursor,
} from './notes.ts';
import type {
  BalanceRow,
  BatchBalanceRow,
  TreasuryEventCursor,
  TreasuryLane,
  TreasuryLaneDeps,
  TreasuryRefreshResult,
  TreasurySyncOptions,
  TreasurySyncResult,
} from './types.ts';
import {
  TREASURY_PASS_SQL,
  treasuryBudgetPerSecond,
  treasuryPriceHash,
  writeTreasury,
} from './valuation.ts';

export function createTreasuryLane(deps: TreasuryLaneDeps): TreasuryLane {
  const log = deps.logger ?? defaultLogger;
  const thresholdBps = deps.thresholdBps ?? DEFAULT_REVALUE_THRESHOLD_BPS;
  const configuredIntervalMs = deps.intervalMs ?? DEFAULT_TREASURY_INTERVAL_MS;
  const targetCycleSeconds = Math.max(
    1,
    Math.floor(deps.targetCycleSeconds ?? DEFAULT_TARGET_CYCLE_SECONDS),
  );
  const roundSeconds = Math.max(1, Math.floor(deps.roundSeconds ?? configuredIntervalMs / 1000));
  const maxWindowRows = Math.max(1, Math.floor(deps.maxWindowRows ?? TREASURY_MAX_WINDOW_ROWS));
  const now = deps.now ?? (() => Date.now());

  // The note is this lane's own state: the price hash decides whether the next
  // pass scans at all, the cursor is the rolling window position, the duration
  // drives the effective interval health reports, and the last real pass's
  // start time is what the measured cycle is computed from. A read/write failure
  // is logged and never blocks a pass.
  // Intermediate sub-batch notes persist progress with a null price hash (an
  // interrupted round must not arm the skip); the round-completing note and
  // every returned result carry the real hash.
  async function recordPass(
    result: Omit<TreasuryRefreshResult, 'priceHash'> & { priceHash: string | null },
    previousRoundAt: number | null,
    priceSnapshotAgeSeconds: number | null,
  ): Promise<void> {
    try {
      await recordTreasurySummary(deps.pool, {
        ...result,
        skipped: result.skipped === true,
        previousRoundAt,
        priceSnapshotAgeSeconds,
      });
    } catch (error) {
      log.warn({ error: errorMessage(error) }, 'could not record the treasury lane pass');
    }
  }

  function logIntervalGrowth(
    previousIntervalMs: number | null,
    intervalMs: number,
    lastDurationMs: number,
  ): void {
    if (intervalMs <= configuredIntervalMs) return;
    // Log only when the effective interval actually grows: a steady overrun
    // would otherwise print one line per tick forever.
    const previous = previousIntervalMs ?? configuredIntervalMs;
    if (intervalMs <= previous) return;
    log.info(
      { configuredIntervalMs, intervalMs, lastDurationMs },
      'treasury lane interval grew to fit the last pass duration',
    );
  }

  // Symbol -> pricing facts, independent of traversal order: every chain
  // listing a symbol must agree on decimals and price family (addresses may
  // differ per chain). A disagreement is a config bug, not a pricing input.
  const catalog = new Map<TreasurySymbol, TreasuryAssetSpec>();
  for (const chainId of Object.keys(deps.whitelist)
    .map(Number)
    .sort((a, b) => a - b)) {
    for (const asset of deps.whitelist[chainId] ?? []) {
      const existing = catalog.get(asset.symbol);
      if (existing === undefined) {
        catalog.set(asset.symbol, {
          symbol: asset.symbol,
          decimals: asset.decimals,
          priceFamily: asset.priceFamily,
        });
        continue;
      }
      if (existing.decimals !== asset.decimals || existing.priceFamily !== asset.priceFamily) {
        throw new Error(
          `treasury whitelist for ${asset.symbol} disagrees across chains (decimals/priceFamily)`,
        );
      }
    }
  }

  async function syncWithoutGovernor(
    verseId: bigint,
    rows: readonly BalanceRow[],
    options?: TreasurySyncOptions,
  ): Promise<TreasurySyncResult> {
    // No governor yet is "treasury not verifiable", not a real zero: writing 0
    // would remove the verse from reconcile's missing-treasury repair channel,
    // which requires treasury_usd IS NULL. A stored non-empty snapshot may
    // simply be a momentarily-null subgraph answer, so it is preserved.
    const stored = parseTreasuryAssets(rows[0]!.treasury_assets);
    const hasSnapshot = stored !== null && stored.size > 0;
    if (hasSnapshot) {
      log.warn(
        { verseId: verseId.toString() },
        'no governor resolved but a treasury snapshot exists; preserving it',
      );
      return {
        verseId: verseId.toString(),
        treasuryChainId: null,
        written: false,
        superseded: false,
        failedTokens: [],
      };
    }
    const sealed = rows.some((row) => row.stage === 'locked' || row.stage === 'unlocked');
    // With no whitelisted chain among the landed set there is no governor to
    // wait for; the empty placeholder is the correct answer, not a retry.
    const hasWhitelistedChain = landedChains(rows).some(
      (chainId) => (deps.whitelist[chainId]?.length ?? 0) > 0,
    );
    if (sealed && hasWhitelistedChain && options?.retrySealedWithoutGovernor === true) {
      // The verse settled but the governor is not visible yet (a deploy event
      // indexed a block later, or a lagging governance chain). Keep the dirty
      // row retryable instead of writing the placeholder and clearing retry.
      log.warn(
        { verseId: verseId.toString() },
        'sealed verse has no resolver governor yet; keeping the dirty retry',
      );
      return {
        verseId: verseId.toString(),
        treasuryChainId: null,
        written: false,
        superseded: false,
        failedTokens: [],
      };
    }
    const readAt = await readDatabaseNow(deps.pool);
    const outcome = await writeTreasury(deps.pool, verseId, {}, null, readAt);
    if (outcome.written && !outcome.superseded) await deps.pacer?.pace(1, deps.signal);
    return {
      verseId: verseId.toString(),
      treasuryChainId: null,
      written: outcome.written,
      superseded: outcome.superseded,
      failedTokens: [],
    };
  }

  async function syncWithGovernor(
    verseId: bigint,
    treasuryChainId: number,
    governor: Address,
    previousAssets: unknown,
  ): Promise<TreasurySyncResult> {
    const tokens = deps.whitelist[treasuryChainId] ?? [];
    // Stamp the read before the RPC: everything this snapshot could have seen
    // happened at or after this moment, so it is the write-side version.
    const readAt = await readDatabaseNow(deps.pool);
    // The lane's ONE RPC call: all whitelisted tokens for this verse at once.
    const reads = await deps.balances.readBalances(treasuryChainId, governor, tokens);

    // Keep symbols outside this chain's whitelist for audit; only a symbol
    // whose balance was actually read is replaced or removed below.
    const assets: Record<string, string> = {};
    const stored = parseTreasuryAssets(previousAssets);
    if (stored !== null) {
      for (const [symbol, amount] of stored) assets[symbol] = amount.toString();
    }
    const balances = new Map<string, bigint>();
    const failedTokens: TreasurySymbol[] = [];
    for (const token of tokens) {
      const amount = reads.get(token.address.toLowerCase());
      if (amount === undefined || amount === null) {
        failedTokens.push(token.symbol);
        continue;
      }
      if (amount > 0n) {
        assets[token.symbol] = amount.toString();
        balances.set(token.symbol, amount);
      } else {
        delete assets[token.symbol];
      }
    }

    if (failedTokens.length > 0) {
      // A failed read is not zero: keep the last complete snapshot and let the
      // caller's dirty retry try again.
      log.warn(
        { verseId: verseId.toString(), chainId: treasuryChainId, failedTokens },
        'treasury balance read incomplete; stored snapshot preserved',
      );
      return {
        verseId: verseId.toString(),
        treasuryChainId,
        written: false,
        superseded: false,
        failedTokens,
      };
    }

    const priceOf = createTreasuryPriceResolver([treasuryChainId], deps.whitelist, deps.prices());
    const valuation = treasuryUsdMicros(tokens, balances, priceOf);
    // An unpriced held asset leaves the verse unvalued as a whole: publish
    // NULL, never a partial sum — the SQL revaluation applies the same
    // `unpriced > 0` rule. `treasury_assets` still carries every balance read.
    const usd = valuation.unpriced.length > 0 ? null : formatUsdMicros(valuation.usdMicros);
    const outcome = await writeTreasury(deps.pool, verseId, assets, usd, readAt);
    if (outcome.written && !outcome.superseded) await deps.pacer?.pace(1, deps.signal);
    return {
      verseId: verseId.toString(),
      treasuryChainId,
      written: outcome.written,
      superseded: outcome.superseded,
      failedTokens: [],
    };
  }

  return {
    async pollEvents() {
      const feed = deps.events;
      const dirty = deps.dirty;
      if (feed === undefined || dirty === undefined) {
        return { queued: 0, chains: 0, errors: 0, errorChains: [] };
      }
      deps.signal?.throwIfAborted();
      let cursor: TreasuryEventCursor;
      try {
        cursor = await readEventCursor(deps.pool);
      } catch (error) {
        log.warn(
          { error: errorMessage(error) },
          'treasury event cursor read failed; poll skipped this tick',
        );
        return {
          queued: 0,
          chains: feed.chains.length,
          errors: 1,
          errorChains: [...feed.chains],
        };
      }

      const refs: DirtyRef[] = [];
      const errorChains: number[] = [];
      for (const chainId of [...feed.chains].sort((a, b) => a - b)) {
        deps.signal?.throwIfAborted();
        try {
          const head = await feed.reader.fetchTreasuryHead(chainId, deps.signal);
          let entry = cursor.get(chainId);
          if (entry === undefined || entry.deployment !== head.deployment) {
            // A fresh cursor (first poll) or a new subgraph deployment id
            // (full reindex/graft) starts at the current head block. Older
            // snapshots belong to backfill; trusting a cursor from another
            // deployment would skip the re-indexed rows' older events.
            const start = head.block * 1_000_000n - 1n;
            if (entry !== undefined) {
              log.warn(
                { chainId, from: entry.deployment, to: head.deployment },
                'treasury event feed deployment changed; cursor reset to the head block',
              );
            }
            entry = {
              deployment: head.deployment,
              cursors: emptyTreasuryEventCursors(start < 0n ? 0n : start),
            };
          }
          const page = await feed.reader.fetchTreasuryEvents(
            chainId,
            entry.cursors,
            feed.pageSize,
            deps.signal,
          );
          for (const verseId of page.verseIds) {
            refs.push({ chainId, verseId, lane: 'treasury' });
          }
          cursor.set(chainId, { deployment: head.deployment, cursors: page.cursors });
        } catch (error) {
          if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
          errorChains.push(chainId);
          log.warn(
            { chainId, error: errorMessage(error) },
            'treasury event head/feed read failed; cursor kept for the next tick',
          );
        }
      }

      if (refs.length > 0) {
        try {
          // One atomic upsert (chunked inside the store): a new row starts at
          // attempts 0, an exhausted row is revived, and a healthy row keeps
          // its backoff. A per-row enqueue loop would be 9k round-trips at the
          // page cap; a plain enqueue would leave exhausted rows dead.
          if (dirty.enqueueOrReviveDirty !== undefined) {
            await dirty.enqueueOrReviveDirty(refs);
          } else {
            for (const ref of refs) {
              await dirty.enqueueDirty(ref.chainId, ref.verseId, 'treasury');
            }
          }
        } catch (error) {
          errorChains.push(...feed.chains);
          log.warn(
            { error: errorMessage(error), queued: refs.length },
            'treasury event enqueue failed; cursor kept for the next tick',
          );
          return {
            queued: 0,
            chains: feed.chains.length,
            errors: errorChains.length,
            errorChains,
          };
        }
      }

      try {
        await writeEventCursor(deps.pool, cursor, errorChains);
      } catch (error) {
        errorChains.push(...feed.chains);
        log.warn(
          { error: errorMessage(error) },
          'treasury event cursor write failed; events re-read next tick',
        );
      }
      if (refs.length > 0) {
        log.info(
          { queued: refs.length, chains: feed.chains.length, errors: errorChains.length },
          'treasury event feed enqueued verse re-reads',
        );
      }
      return {
        queued: refs.length,
        chains: feed.chains.length,
        errors: errorChains.length,
        errorChains: [...new Set(errorChains)],
      };
    },

    async refreshValuation() {
      deps.signal?.throwIfAborted();
      const startedAt = now();
      const prices = deps.prices();
      // Sampled where the valuation reads the snapshot, not when the note is
      // written: the note must say how old the price was when it was used, and a
      // long pass would otherwise under-report its age by the pass duration.
      const priceSnapshotAgeSeconds = deps.priceSnapshotAgeSeconds?.() ?? null;
      const priceHash = treasuryPriceHash(prices);
      let previous = EMPTY_NOTE;
      try {
        previous = await readLaneNote(deps.pool);
      } catch (error) {
        // A missing/unreadable note only loses the skip opportunity; the pass
        // itself must still run.
        log.warn(
          { error: errorMessage(error) },
          'treasury lane note read failed; revaluing every candidate this pass',
        );
      }

      if (previous.priceHash !== null && previous.priceHash === priceHash) {
        const lastDurationMs = previous.lastDurationMs ?? 0;
        const intervalMs = Math.max(configuredIntervalMs, lastDurationMs * 2);
        logIntervalGrowth(previous.intervalMs, intervalMs, lastDurationMs);
        const skipped: TreasuryRefreshResult = {
          candidates: 0,
          written: 0,
          skippedStable: 0,
          skippedUnchangedPrices: true,
          durationMs: Math.max(0, now() - startedAt),
          unpricedAssets: previous.unpricedAssets,
          priceHash,
          intervalMs,
          lastDurationMs,
          skipped: true,
          targetCycleSeconds,
          budgetPerSecond: previous.budgetPerSecond ?? 0,
          measuredCycleSeconds: previous.measuredCycleSeconds,
          cursor: (previous.cursor ?? 0n).toString(),
        };
        // The rotation did not advance: the last measurement and its reference
        // point both stand.
        await recordPass(skipped, previous.previousRoundAt, priceSnapshotAgeSeconds);
        return skipped;
      }

      const pricesParam = pricesJson(prices);
      const whitelistParam = whitelistJson(deps.whitelist);

      // The budget is derived from the table size once per pass; the round
      // covers budget × round seconds, so the rate stays constant as rows grow.
      const counted = await queryLongOnce<{ rows: string }>(
        deps.pool,
        'SELECT count(*)::text AS rows FROM verse_totals',
        [],
      );
      const rows = Number(counted.rows[0]?.rows ?? 0);
      const budgetPerSecond = treasuryBudgetPerSecond(rows, targetCycleSeconds);
      const roundRows = Math.max(1, budgetPerSecond * roundSeconds);
      // One statement never spans more than maxWindowRows: a bigger round runs
      // as committed sub-batches, so statement cost stays bounded whatever the
      // table size (the 120 s statement budget in db.ts does not scale with it).
      const windowSize = Math.min(roundRows, maxWindowRows);

      let cursor = previous.cursor ?? 0n;
      let remaining = roundRows;
      let candidates = 0;
      let written = 0;
      let elapsedMs = 0;
      let measuredCycleSeconds = previous.measuredCycleSeconds;
      const unpricedAssets: Partial<Record<TreasurySymbol, number>> = {};

      while (remaining > 0) {
        deps.signal?.throwIfAborted();
        const win = Math.min(windowSize, remaining);
        // One statement per window: value, threshold, write and stats together,
        // so the valuation prefix is evaluated once and no per-verse row
        // reaches Node.
        // The write guard compares the stored snapshot version with the one the
        // statement read (a concurrent balance write wins) and with this stamp
        // (a snapshot read after the pass started waits for the next pass).
        const readAt = await readDatabaseNow(deps.pool);
        const pass = await queryLongOnce<{
          window_rows: string;
          last_verse_id: string | null;
          has_more: boolean;
          candidates: string;
          unpriced: unknown;
          written: string;
        }>(deps.pool, TREASURY_PASS_SQL, [
          pricesParam,
          whitelistParam,
          cursor.toString(),
          win.toString(),
          thresholdBps,
          readAt,
        ]);
        const passRow = pass.rows[0];
        candidates += Number(passRow?.candidates ?? 0);
        for (const [symbol, count] of Object.entries(parseUnpricedAssets(passRow?.unpriced))) {
          unpricedAssets[symbol as TreasurySymbol] =
            (unpricedAssets[symbol as TreasurySymbol] ?? 0) + count;
        }
        // The top level is a SELECT, so the write count comes from the statement
        // itself instead of the driver's rowCount.
        const passWritten = Number(passRow?.written ?? 0);
        written += passWritten;
        if (passWritten > 0) await deps.pacer?.pace(passWritten, deps.signal);

        const windowRows = Number(passRow?.window_rows ?? 0);
        const lastVerseId = passRow?.last_verse_id ?? null;
        cursor =
          passRow?.has_more === true && windowRows > 0 && lastVerseId !== null
            ? BigInt(lastVerseId) + 1n
            : 0n;
        remaining -= windowRows;

        // The note is persisted per committed sub-batch: the cursor never runs
        // ahead of committed work, a mid-round crash resumes at the boundary,
        // and replaying a committed sub-batch is a threshold no-op.
        elapsedMs = Math.max(0, now() - startedAt);
        const roundComplete = remaining <= 0 || cursor === 0n;
        // Measured, not derived: the cycle is the spacing of the last two real
        // pass starts times the passes one rotation takes, so a skipped tick
        // shows up as a longer cycle. The pass count comes from the window
        // size, never from what the wrapping pass happened to process: its tail
        // can be a single row. Before two passes there is nothing to measure.
        if (roundComplete && previous.previousRoundAt !== null && rows > 0) {
          const passesPerCycle = Math.ceil(rows / Math.min(roundRows, rows));
          measuredCycleSeconds = Math.max(
            1,
            Math.round(((startedAt - previous.previousRoundAt) / 1000) * passesPerCycle),
          );
        }
        await recordPass(
          {
            candidates,
            written,
            // Same unit on both sides: candidates counts verses, written is the
            // pass statement's RETURNING count, so the remainder is
            // stable/corrupt/NULL-skip.
            skippedStable: Math.max(0, candidates - written),
            skippedUnchangedPrices: false,
            durationMs: elapsedMs,
            unpricedAssets,
            // An interrupted round must never arm the whole-pass skip: only the
            // sub-batch that completes (or wraps) the round records this round's
            // price vector, so a mid-round crash — or a swallowed note write —
            // leaves a null hash and the next tick re-runs from the committed
            // boundary instead of freezing the unvalued tail at stale prices.
            priceHash: roundComplete ? priceHash : null,
            intervalMs: Math.max(configuredIntervalMs, elapsedMs * 2),
            lastDurationMs: elapsedMs,
            targetCycleSeconds,
            budgetPerSecond,
            measuredCycleSeconds,
            cursor: cursor.toString(),
          },
          startedAt,
          priceSnapshotAgeSeconds,
        );
        if (cursor === 0n) break; // wrapped past the end of the table
      }

      const durationMs = elapsedMs;
      const intervalMs = Math.max(configuredIntervalMs, durationMs * 2);
      logIntervalGrowth(previous.intervalMs, intervalMs, durationMs);
      return {
        candidates,
        written,
        skippedStable: Math.max(0, candidates - written),
        skippedUnchangedPrices: false,
        durationMs,
        unpricedAssets,
        priceHash,
        intervalMs,
        lastDurationMs: durationMs,
        targetCycleSeconds,
        budgetPerSecond,
        measuredCycleSeconds,
        cursor: cursor.toString(),
      };
    },

    async syncBalances(verseId, options) {
      // Structural columns (landed chains, stage) come from verse_metrics; the
      // stored snapshot is verse-level and comes from verse_totals.
      const rows = await query<BalanceRow>(
        deps.pool,
        `SELECT m.chain_id, m.stage, t.landed_chain_ids, t.treasury_assets
         FROM verse_metrics m
         LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
         WHERE m.verse_id = $1::numeric ORDER BY m.chain_id`,
        [verseId.toString()],
      );
      if (rows.rows.length === 0) {
        return {
          verseId: verseId.toString(),
          treasuryChainId: null,
          written: false,
          superseded: false,
          failedTokens: [],
        };
      }

      const candidates = landedChains(rows.rows).filter(
        (chainId) => (deps.whitelist[chainId]?.length ?? 0) > 0,
      );
      let treasuryChainId: number | null = null;
      let governor: Address | null = null;
      for (const chainId of candidates) {
        const resolved = await deps.governors.resolveGovernor(chainId, verseId);
        if (resolved !== null) {
          treasuryChainId = chainId;
          governor = resolved;
          break;
        }
      }

      if (governor === null || treasuryChainId === null) {
        return syncWithoutGovernor(verseId, rows.rows, options);
      }
      return syncWithGovernor(verseId, treasuryChainId, governor, rows.rows[0]?.treasury_assets);
    },

    async syncBalancesBatch(verseIds, options) {
      const unique = [...new Map(verseIds.map((id) => [id.toString(), id])).values()];
      if (unique.length === 0) return new Map<string, TreasurySyncResult>();

      const result = await query<BatchBalanceRow>(
        deps.pool,
        `SELECT m.verse_id::text AS verse_id, m.chain_id, m.stage,
                t.landed_chain_ids, t.treasury_assets
         FROM verse_metrics m
         LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
         WHERE m.verse_id = ANY($1::numeric[])
         ORDER BY m.verse_id::numeric, m.chain_id`,
        [unique.map((id) => id.toString())],
      );
      const byVerse = new Map<string, BalanceRow[]>();
      for (const row of result.rows) {
        const list = byVerse.get(row.verse_id) ?? [];
        list.push(row);
        byVerse.set(row.verse_id, list);
      }

      // One governor query per chain that actually has a candidate verse in
      // this batch (usually one or two), instead of one per verse: three HTTP
      // requests for a 500-verse batch become ~1–3, not 500.
      const neededChains = new Set<number>();
      for (const rows of byVerse.values()) {
        for (const chainId of landedChains(rows)) {
          if ((deps.whitelist[chainId]?.length ?? 0) > 0) neededChains.add(chainId);
        }
      }
      const governed = new Map<number, Map<string, Address | null>>();
      for (const chainId of [...neededChains].sort((a, b) => a - b)) {
        const batch = await deps.governors.resolveGovernors(chainId, unique);
        if (batch.failed > 0) {
          throw new Error(
            `treasury governor batch on chain ${chainId} failed (${batch.failed} page/row failure(s))${
              batch.failure === undefined ? '' : `: ${batch.failure}`
            }`,
          );
        }
        governed.set(chainId, batch.resolved);
      }

      const out = new Map<string, TreasurySyncResult>();
      for (const verseId of unique) {
        const key = verseId.toString();
        const rows = byVerse.get(key);
        if (rows === undefined || rows.length === 0) {
          out.set(key, {
            verseId: key,
            treasuryChainId: null,
            written: false,
            superseded: false,
            failedTokens: [],
          });
          continue;
        }
        const candidates = landedChains(rows).filter(
          (chainId) => (deps.whitelist[chainId]?.length ?? 0) > 0,
        );
        let treasuryChainId: number | null = null;
        let governor: Address | null = null;
        for (const chainId of candidates) {
          const resolved = governed.get(chainId)?.get(key) ?? null;
          if (resolved !== null) {
            treasuryChainId = chainId;
            governor = resolved;
            break;
          }
        }
        if (governor === null || treasuryChainId === null) {
          out.set(key, await syncWithoutGovernor(verseId, rows, options));
        } else {
          out.set(
            key,
            await syncWithGovernor(verseId, treasuryChainId, governor, rows[0]?.treasury_assets),
          );
        }
      }
      return out;
    },
  };
}
