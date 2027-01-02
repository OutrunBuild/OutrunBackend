import { aggregateSwapsToMinuteBuckets } from './math.ts';
import type {
  BlockHeader,
  CandleBucketRow,
  CandlePoolMeta,
  CandlePoolRecord,
  CandleSwap,
  RawCandleSwap,
} from './types.ts';

export type LedgerApplyResult = {
  reorg: { commonAncestor: bigint | null } | null;
  addedSwaps: number;
  duplicateSwaps: number;
  bucketsChanged: boolean;
};

export type ReconcileInput = {
  headers: readonly BlockHeader[];
  swaps: readonly CandleSwap[];
};

export function swapKey(blockNumber: bigint, logIndex: number): string {
  return `${blockNumber.toString()}:${logIndex}`;
}

function toPoolMeta(record: CandlePoolRecord): CandlePoolMeta {
  return {
    poolId: record.poolId,
    verseId: record.verseId,
    currency0: record.currency0,
    currency1: record.currency1,
    uAsset: record.uAsset,
    startPriceX96: record.startPriceX96,
    memecoinDecimals: record.memecoinDecimals,
    uAssetDecimals: record.uAssetDecimals,
  };
}

function toRawSwap(swap: CandleSwap): RawCandleSwap {
  return {
    id: swapKey(swap.blockNumber, swap.logIndex),
    chainId: swap.chainId,
    poolId: swap.poolId,
    verseId: swap.verseId,
    amount0: swap.amount0,
    amount1: swap.amount1,
    sqrtPriceX96: swap.sqrtPriceX96,
    blockNumber: swap.blockNumber,
    blockHash: swap.blockHash,
    logIndex: swap.logIndex,
    blockTimestamp: swap.blockTimestamp,
  };
}

/**
 * In-memory canonical tail for one chain from `overlayStartBlock` onward.
 * Canonical swaps are keyed by (blockNumber, logIndex) and carry blockHash;
 * duplicate logs are idempotent and a reorg truncates to the common ancestor
 * before rebuilding minute buckets.
 */
export type TailLedger = {
  readonly chainId: number;
  overlayStartBlock(): bigint;
  overlayStartHash(): string;
  setOverlayStart(blockNumber: bigint, hash: string): void;
  addPool(record: CandlePoolRecord): void;
  removePool(poolId: string): void;
  setPools(records: readonly CandlePoolRecord[]): void;
  seedPriorClose(verseId: bigint, closePrice: number): void;
  priorClose(verseId: bigint): number | undefined;
  appendHeaders(headers: readonly BlockHeader[]): boolean;
  reconcile(input: ReconcileInput): LedgerApplyResult;
  applyLive(
    header: BlockHeader,
    swaps: readonly CandleSwap[],
  ): { added: number; duplicate: number; reorgNeeded: boolean };
  applySwaps(swaps: readonly CandleSwap[]): { added: number; duplicate: number };
  rollbackAfter(blockNumber: bigint): number;
  removePromoted(
    throughTs: bigint,
    newOverlayStartBlock: bigint,
    newOverlayStartHash: string,
  ): number;
  blocks(): BlockHeader[];
  swaps(): CandleSwap[];
  buckets(): CandleBucketRow[];
  bucketsForVerse(verseId: bigint): CandleBucketRow[];
  latestBlock(): BlockHeader | null;
  latestSwapTimestamp(): bigint | null;
  tailBlockCount(): bigint;
  exceedsMaxTailBlocks(maxTailBlocks: bigint): boolean;
  swapCount(): number;
};

export function createTailLedger(options: {
  chainId: number;
  overlayStartBlock: bigint;
  overlayStartHash: string;
  pools?: readonly CandlePoolRecord[];
  priorCloseByVerse?: ReadonlyMap<string, number>;
}): TailLedger {
  const chainId = options.chainId;
  let overlayStartBlock = options.overlayStartBlock;
  let overlayStartHash = options.overlayStartHash.toLowerCase();
  const blockHeaders = new Map<bigint, BlockHeader>();
  const swapMap = new Map<string, CandleSwap>();
  const poolMetas = new Map<string, CandlePoolMeta>();
  const priorCloseByVerse = new Map<string, number>(options.priorCloseByVerse ?? []);
  let bucketRows: CandleBucketRow[] = [];
  let bucketDirty = true;

  for (const record of options.pools ?? []) {
    poolMetas.set(record.poolId.toLowerCase(), toPoolMeta(record));
  }

  const rebuildBuckets = (): void => {
    if (!bucketDirty) return;
    const swaps = [...swapMap.values()].map(toRawSwap);
    bucketRows = aggregateSwapsToMinuteBuckets(swaps, poolMetas, priorCloseByVerse);
    bucketDirty = false;
  };

  const markDirty = (): void => {
    bucketDirty = true;
  };

  const validateSwapBlock = (swap: CandleSwap, header: BlockHeader | undefined): boolean => {
    if (header === undefined) return false;
    if (header.number !== swap.blockNumber) return false;
    return header.hash === swap.blockHash;
  };

  const applySwapInternal = (swap: CandleSwap): 'added' | 'duplicate' | 'invalid' => {
    const key = swapKey(swap.blockNumber, swap.logIndex);
    const existing = swapMap.get(key);
    if (existing !== undefined) {
      if (existing.blockHash === swap.blockHash) return 'duplicate';
      return 'invalid';
    }
    const header = blockHeaders.get(swap.blockNumber);
    const normalized = {
      ...swap,
      blockHash: swap.blockHash.toLowerCase(),
      poolId: swap.poolId.toLowerCase(),
    };
    if (header === undefined || !validateSwapBlock(normalized, header)) return 'invalid';
    normalized.blockTimestamp = header.timestamp;
    swapMap.set(key, normalized);
    return 'added';
  };

  const rollbackAfter = (blockNumber: bigint): number => {
    let removed = 0;
    for (const [number, header] of blockHeaders) {
      if (number > blockNumber) {
        blockHeaders.delete(number);
        void header;
      }
    }
    for (const [key, swap] of swapMap) {
      if (swap.blockNumber > blockNumber) {
        swapMap.delete(key);
        removed += 1;
      }
    }
    if (removed > 0) markDirty();
    return removed;
  };

  const applySwaps = (swaps: readonly CandleSwap[]): { added: number; duplicate: number } => {
    let added = 0;
    let duplicate = 0;
    for (const swap of swaps) {
      const outcome = applySwapInternal(swap);
      if (outcome === 'added') {
        added += 1;
        markDirty();
      } else if (outcome === 'duplicate') {
        duplicate += 1;
      } else {
        // A swap whose blockHash disagrees with the canonical header is not
        // applied; the next reconcile repairs the canonical range.
        throw new Error(
          `swap at block ${swap.blockNumber.toString()} does not match the canonical block hash`,
        );
      }
    }
    if (added > 0) rebuildBuckets();
    return { added, duplicate };
  };

  return {
    chainId,
    overlayStartBlock: () => overlayStartBlock,
    overlayStartHash: () => overlayStartHash,
    setOverlayStart(blockNumber, hash) {
      overlayStartBlock = blockNumber;
      overlayStartHash = hash.toLowerCase();
    },
    addPool(record) {
      poolMetas.set(record.poolId.toLowerCase(), toPoolMeta(record));
      markDirty();
      rebuildBuckets();
    },
    removePool(poolId) {
      if (poolMetas.delete(poolId.toLowerCase())) {
        markDirty();
        rebuildBuckets();
      }
    },
    setPools(records) {
      poolMetas.clear();
      for (const record of records) poolMetas.set(record.poolId.toLowerCase(), toPoolMeta(record));
      markDirty();
      rebuildBuckets();
    },
    seedPriorClose(verseId, closePrice) {
      if (Number.isFinite(closePrice) && closePrice > 0) {
        priorCloseByVerse.set(verseId.toString(), closePrice);
        markDirty();
      }
    },
    priorClose(verseId) {
      return priorCloseByVerse.get(verseId.toString());
    },
    appendHeaders(headers) {
      if (headers.length === 0) return true;
      const sorted = [...headers].sort((a, b) =>
        a.number < b.number ? -1 : a.number > b.number ? 1 : 0,
      );
      for (let i = 1; i < sorted.length; i += 1) {
        const previous = sorted[i - 1]!;
        const current = sorted[i]!;
        if (current.number !== previous.number + 1n) return false;
        if (current.parentHash !== previous.hash) return false;
      }
      const currentLatest = [...blockHeaders.values()].reduce<BlockHeader | null>(
        (latest, header) => (latest === null || header.number > latest.number ? header : latest),
        null,
      );
      const first = sorted[0]!;
      if (currentLatest === null) {
        if (first.number !== overlayStartBlock) return false;
        if (first.hash !== overlayStartHash) return false;
      } else {
        if (first.number !== currentLatest.number + 1n) return false;
        if (first.parentHash !== currentLatest.hash) return false;
      }
      for (const header of sorted) {
        const normalized = {
          ...header,
          hash: header.hash.toLowerCase(),
          parentHash: header.parentHash.toLowerCase(),
        };
        const existing = blockHeaders.get(normalized.number);
        if (existing !== undefined && existing.hash !== normalized.hash) return false;
        blockHeaders.set(normalized.number, normalized);
      }
      return true;
    },
    reconcile(input) {
      const headers = [...input.headers]
        .sort((a, b) => (a.number < b.number ? -1 : a.number > b.number ? 1 : 0))
        .filter((header) => header.number >= overlayStartBlock);
      // Only check parent linkage where two provided headers are consecutive;
      // the worker fetches headers only for blocks with relevant logs.
      for (let i = 1; i < headers.length; i += 1) {
        const previous = headers[i - 1]!;
        const current = headers[i]!;
        if (current.number === previous.number + 1n && current.parentHash !== previous.hash) {
          throw new Error('canonical block headers do not form a parent chain');
        }
      }
      if (headers.length > 0 && headers[0]!.number !== overlayStartBlock) {
        throw new Error('canonical headers do not cover overlay_start_block');
      }
      const newByNumber = new Map<bigint, BlockHeader>();
      for (const header of headers) {
        newByNumber.set(header.number, {
          ...header,
          hash: header.hash.toLowerCase(),
          parentHash: header.parentHash.toLowerCase(),
        });
      }
      const existingNumbers = [...blockHeaders.keys()]
        .filter((number) => number >= overlayStartBlock)
        .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
      const mismatchNumbers: bigint[] = [];
      const maxIncoming =
        headers.length === 0 ? overlayStartBlock - 1n : headers[headers.length - 1]!.number;
      for (const number of existingNumbers) {
        const existing = blockHeaders.get(number)!;
        if (number > maxIncoming) {
          mismatchNumbers.push(number);
          continue;
        }
        const incoming = newByNumber.get(number);
        if (incoming === undefined) {
          // The block previously carried a relevant log and no longer does.
          mismatchNumbers.push(number);
        } else if (incoming.hash !== existing.hash) {
          mismatchNumbers.push(number);
        }
      }
      const earliestMismatch =
        mismatchNumbers.length === 0
          ? null
          : mismatchNumbers.reduce((min, cur) => (cur < min ? cur : min));
      const reorg =
        earliestMismatch === null
          ? null
          : {
              commonAncestor: earliestMismatch > overlayStartBlock ? earliestMismatch - 1n : null,
            };
      let commonAncestorHeader: BlockHeader | null = null;
      if (reorg !== null) {
        if (reorg.commonAncestor === null) {
          blockHeaders.clear();
          swapMap.clear();
          markDirty();
        } else {
          commonAncestorHeader = blockHeaders.get(reorg.commonAncestor) ?? null;
          rollbackAfter(reorg.commonAncestor);
        }
      }
      // Adopt the canonical headers.
      for (const header of headers) {
        blockHeaders.set(header.number, {
          ...header,
          hash: header.hash.toLowerCase(),
          parentHash: header.parentHash.toLowerCase(),
        });
      }
      if (headers.length > 0 && headers[0]!.number === overlayStartBlock) {
        overlayStartHash = headers[0]!.hash.toLowerCase();
      }
      if (reorg !== null && reorg.commonAncestor !== null && commonAncestorHeader !== null) {
        // Rollback removed the ancestor header only when it was above the cut;
        // restore it so the ledger keeps a verifiable anchor for the next gap.
        const original = commonAncestorHeader;
        if (original.hash === newByNumber.get(original.number)?.hash) {
          blockHeaders.set(original.number, original);
        }
      }
      // In a full reconcile, swaps are the complete canonical set in range; the
      // caller passes all swaps from overlay_start_block, so removed logs vanish.
      let added = 0;
      let duplicate = 0;
      const pendingKeys = new Set<string>();
      for (const swap of input.swaps) {
        const key = swapKey(swap.blockNumber, swap.logIndex);
        pendingKeys.add(key);
        const outcome = applySwapInternal(swap);
        if (outcome === 'added') {
          added += 1;
          markDirty();
        } else if (outcome === 'duplicate') {
          duplicate += 1;
        } else {
          throw new Error(`invalid swap block hash at block ${swap.blockNumber.toString()}`);
        }
      }
      // Remove ledger swaps in the covered canonical range that are no longer canonical.
      let removedSwaps = 0;
      for (const [key, swap] of swapMap) {
        if (swap.blockNumber < overlayStartBlock || swap.blockNumber > maxIncoming) continue;
        if (!pendingKeys.has(key)) {
          swapMap.delete(key);
          removedSwaps += 1;
          markDirty();
        }
      }
      rebuildBuckets();
      return {
        reorg,
        addedSwaps: added,
        duplicateSwaps: duplicate,
        bucketsChanged: added > 0 || removedSwaps > 0 || reorg !== null,
      };
    },
    applyLive(header, swaps) {
      const normalized: BlockHeader = {
        ...header,
        hash: header.hash.toLowerCase(),
        parentHash: header.parentHash.toLowerCase(),
      };
      const existing = blockHeaders.get(normalized.number);
      if (existing !== undefined) {
        if (existing.hash !== normalized.hash) {
          return { added: 0, duplicate: 0, reorgNeeded: true };
        }
      } else {
        const latest = [...blockHeaders.values()].reduce<BlockHeader | null>(
          (max, item) => (max === null || item.number > max.number ? item : max),
          null,
        );
        if (normalized.number < overlayStartBlock) {
          return { added: 0, duplicate: 0, reorgNeeded: true };
        }
        if (latest === null) {
          if (normalized.number === overlayStartBlock && normalized.hash !== overlayStartHash) {
            return { added: 0, duplicate: 0, reorgNeeded: true };
          }
        } else if (normalized.number <= latest.number) {
          return { added: 0, duplicate: 0, reorgNeeded: true };
        } else if (normalized.number > latest.number + 1n) {
          return { added: 0, duplicate: 0, reorgNeeded: true };
        } else if (normalized.parentHash !== latest.hash) {
          return { added: 0, duplicate: 0, reorgNeeded: true };
        }
        blockHeaders.set(normalized.number, normalized);
      }
      let added = 0;
      let duplicate = 0;
      for (const swap of swaps) {
        const outcome = applySwapInternal(swap);
        if (outcome === 'added') {
          added += 1;
          markDirty();
        } else if (outcome === 'duplicate') {
          duplicate += 1;
        } else {
          throw new Error(
            `swap at block ${swap.blockNumber.toString()} does not match the canonical block hash`,
          );
        }
      }
      if (added > 0) rebuildBuckets();
      return { added, duplicate, reorgNeeded: false };
    },
    applySwaps,
    rollbackAfter,
    removePromoted(throughTs, newOverlayStartBlock, newOverlayStartHash) {
      let removed = 0;
      for (const [key, swap] of swapMap) {
        if (swap.blockTimestamp < throughTs) {
          swapMap.delete(key);
          removed += 1;
        }
      }
      for (const number of [...blockHeaders.keys()]) {
        if (number < newOverlayStartBlock) blockHeaders.delete(number);
      }
      overlayStartBlock = newOverlayStartBlock;
      overlayStartHash = newOverlayStartHash.toLowerCase();
      if (removed > 0) markDirty();
      rebuildBuckets();
      return removed;
    },
    blocks() {
      return [...blockHeaders.values()].sort((a, b) =>
        a.number < b.number ? -1 : a.number > b.number ? 1 : 0,
      );
    },
    swaps() {
      return [...swapMap.values()].sort((a, b) => {
        if (a.blockNumber !== b.blockNumber) return a.blockNumber < b.blockNumber ? -1 : 1;
        return a.logIndex - b.logIndex;
      });
    },
    buckets() {
      rebuildBuckets();
      return bucketRows;
    },
    bucketsForVerse(verseId) {
      rebuildBuckets();
      return bucketRows.filter((row) => row.verseId === verseId);
    },
    latestBlock() {
      let latest: BlockHeader | null = null;
      for (const header of blockHeaders.values()) {
        if (latest === null || header.number > latest.number) latest = header;
      }
      return latest;
    },
    latestSwapTimestamp() {
      let latest: bigint | null = null;
      for (const swap of swapMap.values()) {
        if (latest === null || swap.blockTimestamp > latest) latest = swap.blockTimestamp;
      }
      return latest;
    },
    tailBlockCount() {
      const latest = [...blockHeaders.values()].reduce<BlockHeader | null>(
        (max, header) => (max === null || header.number > max.number ? header : max),
        null,
      );
      if (latest === null) return 0n;
      if (latest.number < overlayStartBlock) return 0n;
      return latest.number - overlayStartBlock + 1n;
    },
    exceedsMaxTailBlocks(maxTailBlocks) {
      return this.tailBlockCount() > maxTailBlocks;
    },
    swapCount: () => swapMap.size,
  };
}
