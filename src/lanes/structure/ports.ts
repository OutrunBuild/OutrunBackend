// ---------------------------------------------------------------------------
// Ports: RPC reads the lane needs (viem multicall behind injected clients)
// ---------------------------------------------------------------------------

import { erc20Abi, type Address, type PublicClient } from 'viem';

import { createOutrunClient } from '../../rpc.ts';

import { ZERO_ADDRESS } from './constants.ts';
import type { StructureLanePorts, ViemStructurePortsOptions } from './types.ts';

/**
 * Launcher views the lane needs. `getMemeverseByVerseId` declares only a
 * prefix of the on-chain struct: viem decoding ignores tuple tail fields past
 * the declared components, and `memecoin` (the only field read) sits inside
 * the prefix.
 */
export const memeverseViewAbi = [
  {
    type: 'function',
    name: 'getMemeverseByVerseId',
    stateMutability: 'view',
    inputs: [{ name: 'verseId', type: 'uint256' }],
    outputs: [
      {
        name: 'verse',
        type: 'tuple',
        internalType: 'struct IMemeverseLauncher.Memeverse',
        components: [
          { name: 'name', type: 'string' },
          { name: 'symbol', type: 'string' },
          { name: 'uri', type: 'string' },
          { name: 'desc', type: 'string' },
          { name: 'uAsset', type: 'address' },
          { name: 'currentStage', type: 'uint8' },
          { name: 'flashGenesis', type: 'bool' },
          { name: 'memecoin', type: 'address' },
        ],
      },
    ],
  },
] as const;

/** `fundMetaDatas(uAsset) -> (minTotalFund, fundBasedAmount)` on the launcher. */
export const fundMetaAbi = [
  {
    type: 'function',
    name: 'fundMetaDatas',
    stateMutability: 'view',
    inputs: [{ name: 'uAsset', type: 'address' }],
    outputs: [
      { name: '', type: 'uint256' },
      { name: '', type: 'uint256' },
    ],
  },
] as const;

const MAX_MEMECOIN_CACHE_ENTRIES = 100_000;

/** Build the lane's RPC ports from viem public clients over per-chain HTTP RPC. */
export function createViemStructurePorts(options: ViemStructurePortsOptions): StructureLanePorts {
  const clients = new Map<number, PublicClient>();
  // Immutable per (chainId, verseId) once registered on-chain; populated only
  // after totalSupply succeeds so transient or wrong-address reads never stick.
  const memecoinCache = new Map<string, Address>();
  for (const { chainId, rpcUrls } of options.chains) {
    clients.set(chainId, createOutrunClient(chainId, rpcUrls));
  }
  const clientFor = (chainId: number): PublicClient => {
    const client = clients.get(chainId);
    if (client === undefined) throw new Error(`no RPC client configured for chain ${chainId}`);
    return client;
  };
  const launcherFor = (chainId: number): Address => {
    const address = options.launcher[chainId];
    if (address === undefined) {
      throw new Error(`no MemeverseLauncher configured for chain ${chainId}`);
    }
    return address;
  };
  const getCachedMemecoin = (cacheKey: string): Address | undefined => {
    const cached = memecoinCache.get(cacheKey);
    if (cached === undefined) return undefined;
    memecoinCache.delete(cacheKey);
    memecoinCache.set(cacheKey, cached);
    return cached;
  };
  const setCachedMemecoin = (cacheKey: string, memecoin: Address): void => {
    if (memecoinCache.has(cacheKey)) {
      memecoinCache.delete(cacheKey);
    } else if (memecoinCache.size >= MAX_MEMECOIN_CACHE_ENTRIES) {
      const oldest = memecoinCache.keys().next().value;
      if (oldest !== undefined) memecoinCache.delete(oldest);
    }
    memecoinCache.set(cacheKey, memecoin);
  };

  return {
    async readThresholds(chainId) {
      const assets = options.uAssets[chainId] ?? [];
      const out = new Map<string, bigint | null>();
      if (assets.length === 0) return out;
      // viem's generic inference over mapped contract arrays stays wide, so the
      // result shape is pinned structurally here (no any, exact fields).
      const results = (await clientFor(chainId).multicall({
        contracts: assets.map((asset) => ({
          address: launcherFor(chainId),
          abi: fundMetaAbi,
          functionName: 'fundMetaDatas',
          args: [asset],
        })),
        allowFailure: true,
      })) as unknown as Array<
        { status: 'success'; result: [bigint, bigint] } | { status: 'failure'; result: null }
      >;
      results.forEach((entry, index) => {
        out.set(assets[index]!.toLowerCase(), entry.status === 'success' ? entry.result[0] : null);
      });
      return out;
    },

    async readTotalSupplies(chainId, verseIds) {
      const out = new Map<string, bigint | null>();
      if (verseIds.length === 0) return out;
      const client = clientFor(chainId);
      const seen = new Set<string>();
      const resolved: Array<{
        verseId: bigint;
        id: string;
        cacheKey: string;
        memecoin: Address;
        fromCache: boolean;
      }> = [];
      const uncached: Array<{ verseId: bigint; id: string; cacheKey: string }> = [];
      for (const verseId of verseIds) {
        const id = verseId.toString();
        if (seen.has(id)) continue;
        seen.add(id);
        const cacheKey = `${chainId}:${id}`;
        const cached = getCachedMemecoin(cacheKey);
        if (cached !== undefined) {
          resolved.push({ verseId, id, cacheKey, memecoin: cached, fromCache: true });
        } else {
          uncached.push({ verseId, id, cacheKey });
        }
      }
      if (uncached.length > 0) {
        const launcher = launcherFor(chainId);
        const verses = (await client.multicall({
          contracts: uncached.map((item) => ({
            address: launcher,
            abi: memeverseViewAbi,
            functionName: 'getMemeverseByVerseId',
            args: [item.verseId],
          })),
          allowFailure: true,
        })) as unknown as Array<
          { status: 'success'; result: { memecoin: Address } } | { status: 'failure'; result: null }
        >;
        verses.forEach((entry, index) => {
          if (entry.status === 'success' && entry.result.memecoin !== ZERO_ADDRESS) {
            const item = uncached[index]!;
            resolved.push({
              verseId: item.verseId,
              id: item.id,
              cacheKey: item.cacheKey,
              memecoin: entry.result.memecoin,
              fromCache: false,
            });
          }
        });
      }
      if (resolved.length === 0) return out;
      const supplies = (await client.multicall({
        contracts: resolved.map((row) => ({
          address: row.memecoin,
          abi: erc20Abi,
          functionName: 'totalSupply',
        })),
        allowFailure: true,
      })) as unknown as Array<
        { status: 'success'; result: bigint } | { status: 'failure'; result: null }
      >;
      resolved.forEach((row, index) => {
        const entry = supplies[index]!;
        if (entry.status === 'success') {
          if (!row.fromCache) setCachedMemecoin(row.cacheKey, row.memecoin);
          out.set(row.id, entry.result);
        } else {
          out.set(row.id, null);
        }
      });
      return out;
    },

    async readUAssetDecimals(chainId, assets) {
      const out = new Map<string, number | null>();
      if (assets.length === 0) return out;
      const results = (await clientFor(chainId).multicall({
        contracts: assets.map((asset) => ({
          address: asset,
          abi: erc20Abi,
          functionName: 'decimals',
        })),
        allowFailure: true,
      })) as unknown as Array<
        { status: 'success'; result: number } | { status: 'failure'; result: null }
      >;
      assets.forEach((asset, index) => {
        const entry = results[index]!;
        out.set(asset.toLowerCase(), entry.status === 'success' ? Number(entry.result) : null);
      });
      return out;
    },
  };
}
