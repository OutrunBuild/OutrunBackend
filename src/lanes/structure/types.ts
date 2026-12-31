import { type Pool } from 'pg';
import type { Logger } from 'pino';
import type { Address } from 'viem';

import type { Config } from '../../config.ts';
import type { DirtyStore } from '../../ingest/dirty.ts';
import type { GraphReader } from '../../ingest/graph.ts';
import type { WatermarkStore } from '../../ingest/watermark.ts';
import type { RaiseAssetResolver } from '../../metrics/treasury-assets.ts';
import type { Pacer } from '../../pacing.ts';

export type StructureLanePorts = {
  /**
   * uAsset (lowercase) -> minTotalFund for one chain; a null value means the
   * combo read failed (no change conclusion may be drawn from it).
   */
  readThresholds(chainId: number): Promise<Map<string, bigint | null>>;
  /**
   * verseId (string) -> memecoin totalSupply for the chain's locked
   * transitions; null means the read failed for that verse.
   */
  readTotalSupplies(
    chainId: number,
    verseIds: readonly bigint[],
  ): Promise<Map<string, bigint | null>>;
  /**
   * One-off `decimals()` sample for the chain's uAssets (the 18-decimal
   * assumption, checked once by backfill). Keyed by lowercase address; a null
   * value means that token's read failed (unknown, not a zero).
   */
  readUAssetDecimals(
    chainId: number,
    assets: readonly Address[],
  ): Promise<Map<string, number | null>>;
};

export type ViemStructurePortsOptions = {
  chains: ReadonlyArray<{ chainId: number; rpcUrls: readonly string[] }>;
  /** MemeverseLauncher address per chain (verse -> memecoin, fund metadata). */
  launcher: Readonly<Record<number, Address>>;
  /** uAsset addresses to poll per chain — the 9 (chain, uAsset) combos. */
  uAssets: Readonly<Record<number, readonly Address[]>>;
};

export type StructureLaneDeps = {
  pool: Pool;
  config: Config;
  /**
   * Chains the readiness/threshold/scan phases process; defaults to
   * `config.chains`. /recompute narrows it to the requested chain (its dirty
   * store is already verse-scoped) instead of building a scoped Config.
   */
  chains?: readonly number[];
  reader: GraphReader;
  watermark: WatermarkStore;
  dirty: DirtyStore;
  ports: StructureLanePorts;
  logger?: Logger;
  /** Rows per second cap; defaults to config.writeRate. */
  writeRate?: number;
  /**
   * Wall-clock budget for draining dirty(structure) this round (the worker
   * passes half the lane period). Absent or 0 keeps the single-batch
   * behaviour for callers that are not the timed lane (the /recompute path).
   */
  drainBudgetMs?: number;
  /**
   * Run the threshold sync (read the live thresholds and apply any change).
   * The /recompute request path sets false: it recomputes one verse's
   * structural columns but does not publish threshold-derived progress, so no
   * marker/batch snapshot can race the timed lane's batch. The timed lane is
   * the sole progress publisher.
   */
  applyThresholdChanges?: boolean;
  /**
   * Walk each ready chain's change stream after draining dirty(structure).
   * Defaults to true; the /recompute request path sets false because it only
   * recomputes one verse and does not read the scan watermark.
   */
  scanChanges?: boolean;
  /**
   * The worker's shutdown signal. Once it aborts the round leaves at its next
   * loop boundary, before writing anything more; absent for callers that are
   * not the timed lane (the /recompute request path).
   */
  signal?: AbortSignal;
};

/** A chain whose indexer failed the round-start readiness probe. */
export type NotReadyChain = { chainId: number; reason: string };

export type StructureLaneResult = {
  scanned: number;
  written: number;
  /** Present only when a chain is not ready: that chain was skipped this round
   *  (no threshold sync, no dirty re-read, no scan); the others still ran, so
   *  `scanned`/`written` may be non-zero. */
  notReady?: NotReadyChain[];
};

export type ExistingVerseRow = {
  verse_id: string;
  stage: string;
  local_supply: string | null;
};

export type SiblingLegRow = {
  verse_id: string;
  chain_id: number;
  landed_chain_ids: number[];
  genesis_raised: string;
  leverage_interest: string;
  local_holders: number | null;
  local_supply: string | null;
};

export type RoundContext = {
  deps: StructureLaneDeps;
  log: Logger;
  /** The chains the readiness/threshold/scan phases process (deps.chains or config.chains). */
  chains: readonly number[];
  /** chainId -> (raise_asset symbol -> threshold | null-combo-failed) */
  thresholds: Map<number, Map<string, bigint | null>>;
  /** chainId -> last_activity_ts at round start (omni_as_of source). */
  syncTs: Map<number, bigint>;
  /** Chains whose indexer failed the round-start probe: every per-chain step
   *  (threshold sync, dirty re-read, change scan) skips them this round. */
  notReady: ReadonlySet<number>;
  /** uAsset address -> `raise_asset` symbol (the stored column's domain). */
  raiseAssetOf: RaiseAssetResolver;
  pacer: Pacer;
};

export type VerseOutcome = { verseId: bigint; error: string | null };
