import {
  decodeMemeverseReturn,
  decodeUint256,
  encodeDecimalsCall,
  encodeGetMemeverseCall,
  encodeGetVerseIdCall,
} from './abi.ts';
import type { CandleRpc } from './rpc.ts';
import type {
  CandlePoolRecord,
  DecodedSwapLog,
  PoolAuthorizedEvent,
  PoolInitializedEvent,
} from './types.ts';

export type PoolMetadataResolution =
  | {
      kind: 'main';
      verseId: bigint;
      uAsset: string;
      memecoin: string;
      memecoinDecimals: number;
      uAssetDecimals: number;
    }
  | { kind: 'nonMain' };

export type PoolMetadataResolver = (
  initialized: PoolInitializedEvent,
  authorized: PoolAuthorizedEvent,
) => Promise<PoolMetadataResolution>;

export type RegistrySnapshot = {
  registeredPools: number;
  finalizedPools: number;
  pendingEvents: number;
  metadataErrors: number;
  unknownPools: number;
  unknownSwaps: number;
  barrierBlock: bigint | null;
  paused: boolean;
  pauseReason: string | null;
};

export type ReleasedUnknownSwaps = {
  poolId: string;
  swaps: DecodedSwapLog[];
};

const ZERO_ADDRESS = '0x0000000000000000000000000000000000000000';

/**
 * In-memory pool registry for one chain: pairs PoolInitialized with
 * PoolInitializationAuthorized, resolves main-pool metadata through the
 * Launcher + ERC20 decimals, and exposes a fail-closed finalization barrier
 * for anything whose metadata cannot yet be proven.
 */
export type PoolRegistry = {
  loadFinalizedPools(records: readonly CandlePoolRecord[]): void;
  ingestInitialized(event: PoolInitializedEvent): void;
  ingestAuthorized(event: PoolAuthorizedEvent): void;
  resolveAll(resolver: PoolMetadataResolver): Promise<ReleasedUnknownSwaps[]>;
  bufferUnknownSwap(swap: DecodedSwapLog): void;
  rollbackAfter(blockNumber: bigint): string[];
  barrierBlock(): bigint | null;
  registeredPool(poolId: string): CandlePoolRecord | undefined;
  registeredByVerse(verseId: bigint): CandlePoolRecord | undefined;
  registeredPoolIds(): string[];
  registeredRecords(): CandlePoolRecord[];
  snapshot(): RegistrySnapshot;
  isPaused(): boolean;
  markPoolFinalized(poolIds: readonly string[]): void;
};

export type PoolRegistryOptions = {
  chainId: number;
  maxUnknownSwaps?: number;
};

export function createPoolRegistry(options: PoolRegistryOptions): PoolRegistry {
  const chainId = options.chainId;
  const maxUnknownSwaps = options.maxUnknownSwaps ?? 10_000;
  const registered = new Map<string, CandlePoolRecord>();
  const byVerse = new Map<string, string>();
  const initialized = new Map<string, PoolInitializedEvent>();
  const authorized = new Map<string, PoolAuthorizedEvent>();
  const nonMain = new Map<string, bigint>();
  const metadataErrors = new Map<string, { blockNumber: bigint; reason: string }>();
  const unknownSwaps = new Map<string, DecodedSwapLog[]>();
  let unknownSwapCount = 0;
  let paused = false;
  let pauseReason: string | null = null;

  const setPaused = (reason: string): void => {
    if (!paused) {
      paused = true;
      pauseReason = reason;
    }
  };

  const registerRecord = (record: CandlePoolRecord): void => {
    registered.set(record.poolId, record);
    byVerse.set(record.verseId.toString(), record.poolId);
  };

  const rollbackAfter = (blockNumber: bigint): string[] => {
    const removedPoolIds: string[] = [];
    for (const [poolId, record] of registered) {
      if (record.finalized) continue;
      if (record.initBlockNumber > blockNumber) {
        registered.delete(poolId);
        if (byVerse.get(record.verseId.toString()) === poolId) {
          byVerse.delete(record.verseId.toString());
        }
        removedPoolIds.push(poolId);
      }
    }
    for (const [poolId, event] of initialized) {
      if (event.blockNumber > blockNumber) initialized.delete(poolId);
    }
    for (const [poolId, event] of authorized) {
      if (event.blockNumber > blockNumber) authorized.delete(poolId);
    }
    for (const [poolId, block] of nonMain) {
      if (block > blockNumber) nonMain.delete(poolId);
    }
    for (const [poolId, error] of metadataErrors) {
      if (error.blockNumber > blockNumber) metadataErrors.delete(poolId);
    }
    let changed = true;
    while (changed) {
      changed = false;
      for (const [poolId, list] of unknownSwaps) {
        const kept = list.filter((swap) => swap.blockNumber <= blockNumber);
        if (kept.length !== list.length) {
          unknownSwapCount -= list.length - kept.length;
          changed = true;
          if (kept.length === 0) unknownSwaps.delete(poolId);
          else unknownSwaps.set(poolId, kept);
        }
      }
    }
    return removedPoolIds;
  };

  const barrierBlock = (): bigint | null => {
    let barrier: bigint | null = null;
    const consider = (blockNumber: bigint): void => {
      if (barrier === null || blockNumber < barrier) barrier = blockNumber;
    };
    for (const poolId of new Set([...initialized.keys(), ...authorized.keys()])) {
      if (nonMain.has(poolId)) continue;
      if (registered.has(poolId)) continue;
      const error = metadataErrors.get(poolId);
      if (error !== undefined) {
        consider(error.blockNumber);
        continue;
      }
      const init = initialized.get(poolId);
      const auth = authorized.get(poolId);
      const blockNumber = init?.blockNumber ?? auth?.blockNumber;
      if (blockNumber !== undefined) consider(blockNumber);
    }
    for (const error of metadataErrors.values()) consider(error.blockNumber);
    for (const [poolId, swaps] of unknownSwaps) {
      if (registered.has(poolId) || nonMain.has(poolId)) continue;
      for (const swap of swaps) consider(swap.blockNumber);
    }
    return barrier;
  };

  return {
    loadFinalizedPools(records) {
      for (const record of records) {
        const finalized: CandlePoolRecord = { ...record, chainId, finalized: true };
        registerRecord(finalized);
        initialized.delete(record.poolId);
        authorized.delete(record.poolId);
        metadataErrors.delete(record.poolId);
        unknownSwaps.delete(record.poolId);
      }
    },
    ingestInitialized(event) {
      const poolId = event.poolId.toLowerCase();
      if (registered.has(poolId) || nonMain.has(poolId)) return;
      const existing = initialized.get(poolId);
      if (
        existing !== undefined &&
        existing.blockNumber === event.blockNumber &&
        existing.blockHash !== event.blockHash
      ) {
        metadataErrors.set(poolId, {
          blockNumber: event.blockNumber,
          reason: 'conflicting PoolInitialized block hash',
        });
        return;
      }
      if (existing === undefined) initialized.set(poolId, event);
    },
    ingestAuthorized(event) {
      const poolId = event.poolId.toLowerCase();
      if (registered.has(poolId) || nonMain.has(poolId)) return;
      const existing = authorized.get(poolId);
      if (
        existing !== undefined &&
        existing.blockNumber === event.blockNumber &&
        existing.blockHash !== event.blockHash
      ) {
        metadataErrors.set(poolId, {
          blockNumber: event.blockNumber,
          reason: 'conflicting PoolInitializationAuthorized block hash',
        });
        return;
      }
      if (existing === undefined) authorized.set(poolId, event);
    },
    async resolveAll(resolver) {
      const released: ReleasedUnknownSwaps[] = [];
      const poolIds = new Set([...initialized.keys(), ...authorized.keys()]);
      for (const poolId of poolIds) {
        if (registered.has(poolId) || nonMain.has(poolId)) continue;
        const init = initialized.get(poolId);
        const auth = authorized.get(poolId);
        if (init === undefined || auth === undefined) continue;
        const sameBlock = init.blockNumber === auth.blockNumber;
        if (sameBlock && init.blockHash !== auth.blockHash) {
          metadataErrors.set(poolId, {
            blockNumber: init.blockNumber,
            reason: 'initialization events disagree on block hash',
          });
          continue;
        }
        try {
          const resolution = await resolver(init, auth);
          if (resolution.kind === 'nonMain') {
            nonMain.set(
              poolId,
              init.blockNumber <= auth.blockNumber ? init.blockNumber : auth.blockNumber,
            );
            initialized.delete(poolId);
            authorized.delete(poolId);
            const dropped = unknownSwaps.get(poolId);
            if (dropped !== undefined) {
              unknownSwapCount -= dropped.length;
              unknownSwaps.delete(poolId);
            }
            continue;
          }
          const earliest = init.blockNumber <= auth.blockNumber ? init : auth;
          const record: CandlePoolRecord = {
            chainId,
            poolId,
            verseId: resolution.verseId,
            currency0: init.currency0,
            currency1: init.currency1,
            uAsset: resolution.uAsset,
            memecoin: resolution.memecoin,
            startPriceX96: auth.startPriceX96,
            memecoinDecimals: resolution.memecoinDecimals,
            uAssetDecimals: resolution.uAssetDecimals,
            initBlockNumber: earliest.blockNumber,
            initBlockHash: earliest.blockHash,
            finalized: false,
          };
          registerRecord(record);
          initialized.delete(poolId);
          authorized.delete(poolId);
          metadataErrors.delete(poolId);
          const buffered = unknownSwaps.get(poolId);
          if (buffered !== undefined && buffered.length > 0) {
            released.push({ poolId, swaps: buffered });
            unknownSwapCount -= buffered.length;
            unknownSwaps.delete(poolId);
            // New logs can be accepted again once the buffer drains.
            paused = false;
            pauseReason = null;
          }
        } catch (error) {
          metadataErrors.set(poolId, {
            blockNumber: init.blockNumber <= auth.blockNumber ? init.blockNumber : auth.blockNumber,
            reason: error instanceof Error ? error.message : String(error),
          });
        }
      }
      return released;
    },
    bufferUnknownSwap(swap) {
      const poolId = swap.poolId.toLowerCase();
      if (nonMain.has(poolId)) return;
      if (unknownSwapCount >= maxUnknownSwaps) {
        setPaused('unknown swap buffer is full');
        return;
      }
      const list = unknownSwaps.get(poolId);
      if (list === undefined) unknownSwaps.set(poolId, [swap]);
      else list.push(swap);
      unknownSwapCount += 1;
    },
    rollbackAfter,
    barrierBlock,
    registeredPool(poolId) {
      return registered.get(poolId.toLowerCase());
    },
    registeredByVerse(verseId) {
      const poolId = byVerse.get(verseId.toString());
      return poolId === undefined ? undefined : registered.get(poolId);
    },
    registeredPoolIds() {
      return [...registered.keys()];
    },
    registeredRecords() {
      return [...registered.values()];
    },
    snapshot() {
      const errors = metadataErrors.size;
      return {
        registeredPools: registered.size,
        finalizedPools: [...registered.values()].filter((record) => record.finalized).length,
        pendingEvents: new Set([...initialized.keys(), ...authorized.keys()]).size,
        metadataErrors: errors,
        unknownPools: unknownSwaps.size,
        unknownSwaps: unknownSwapCount,
        barrierBlock: barrierBlock(),
        paused,
        pauseReason,
      };
    },
    isPaused: () => paused,
    markPoolFinalized(poolIds) {
      for (const poolId of poolIds) {
        const record = registered.get(poolId.toLowerCase());
        if (record !== undefined) record.finalized = true;
      }
    },
  };
}

function readVerseSide(
  address: string,
  rpc: Pick<CandleRpc, 'call'>,
  launcher: string,
): Promise<bigint> {
  if (address.toLowerCase() === ZERO_ADDRESS) return Promise.resolve(0n);
  return rpc.call(launcher, encodeGetVerseIdCall(address)).then((result) => decodeUint256(result));
}

/** Real Launcher + ERC20 resolver. Any call failure throws and becomes a metadata barrier. */
export function createLauncherPoolMetadataResolver(options: {
  rpc: Pick<CandleRpc, 'call'>;
  launcher: string;
  decimalsCache?: Map<string, number>;
}): PoolMetadataResolver {
  const launcher = options.launcher.toLowerCase();
  const decimalsCache = options.decimalsCache ?? new Map<string, number>();

  const readDecimals = async (address: string): Promise<number> => {
    const key = address.toLowerCase();
    const cached = decimalsCache.get(key);
    if (cached !== undefined) return cached;
    const raw = await options.rpc.call(key, encodeDecimalsCall());
    const parsed = decodeUint256(raw);
    if (parsed > 36n) throw new Error(`decimals out of range for ${key}`);
    const decimals = Number(parsed);
    decimalsCache.set(key, decimals);
    return decimals;
  };

  const readVerse = async (verseId: bigint): Promise<{ uAsset: string; memecoin: string }> => {
    const raw = await options.rpc.call(launcher, encodeGetMemeverseCall(verseId));
    return decodeMemeverseReturn(raw);
  };

  return async (initialized, authorized) => {
    const [verse0, verse1] = await Promise.all([
      readVerseSide(initialized.currency0, options.rpc, launcher),
      readVerseSide(initialized.currency1, options.rpc, launcher),
    ]);
    if ((verse0 === 0n && verse1 === 0n) || (verse0 !== 0n && verse1 !== 0n)) {
      return { kind: 'nonMain' };
    }
    const memecoinIsCurrency0 = verse0 !== 0n;
    const verseId = memecoinIsCurrency0 ? verse0 : verse1;
    const memecoin = memecoinIsCurrency0 ? initialized.currency0 : initialized.currency1;
    const uAsset = memecoinIsCurrency0 ? initialized.currency1 : initialized.currency0;
    const verse = await readVerse(verseId);
    if (verse.uAsset.toLowerCase() !== uAsset.toLowerCase()) {
      throw new Error('Launcher verse uAsset disagrees with pool currencies');
    }
    if (verse.memecoin.toLowerCase() !== memecoin.toLowerCase()) {
      throw new Error('Launcher verse memecoin disagrees with pool currency');
    }
    if (authorized.startPriceX96 <= 0n) {
      throw new Error('PoolInitializationAuthorized startPriceX96 is zero');
    }
    const [memecoinDecimals, uAssetDecimals] = await Promise.all([
      readDecimals(memecoin),
      readDecimals(uAsset),
    ]);
    return {
      kind: 'main',
      verseId,
      uAsset: uAsset.toLowerCase(),
      memecoin: memecoin.toLowerCase(),
      memecoinDecimals,
      uAssetDecimals,
    };
  };
}
