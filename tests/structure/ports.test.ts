import { describe, expect, it } from 'vitest';

import { ZERO_ADDRESS } from '../../src/lanes/structure/constants.ts';
import { createViemStructurePorts } from '../../src/lanes/structure/ports.ts';
import {
  CHAIN_A,
  CHAIN_B,
  FakeRpc,
  LAUNCHER_A,
  LAUNCHER_B,
  MEMECOIN_V7,
  MEMECOIN_V9,
  UUSD,
} from '../helpers/structure-fixtures.ts';

function innerCount(rpc: FakeRpc, functionName: string): number {
  return rpc.calls.flat().filter((call) => call.fn === functionName).length;
}

describe('createViemStructurePorts.readTotalSupplies', () => {
  it('caches memecoin addresses after a successful totalSupply read and still re-reads supply', async () => {
    const rpc = await FakeRpc.start();
    try {
      const ports = createViemStructurePorts({
        chains: [{ chainId: CHAIN_A, rpcUrls: [rpc.url] }],
        launcher: { [CHAIN_A]: LAUNCHER_A },
        uAssets: { [CHAIN_A]: [UUSD] },
      });
      rpc.memecoinOf.set('1', MEMECOIN_V7);
      rpc.supplyOf.set(MEMECOIN_V7, 100n);

      const first = await ports.readTotalSupplies(CHAIN_A, [1n]);
      expect(first.get('1')).toBe(100n);
      expect(rpc.calls.length).toBe(2);
      expect(innerCount(rpc, 'getMemeverseByVerseId')).toBe(1);
      expect(innerCount(rpc, 'totalSupply')).toBe(1);

      rpc.supplyOf.set(MEMECOIN_V7, 250n);
      rpc.calls.length = 0;

      const second = await ports.readTotalSupplies(CHAIN_A, [1n]);
      expect(second.get('1')).toBe(250n);
      expect(rpc.calls.length).toBe(1);
      expect(innerCount(rpc, 'getMemeverseByVerseId')).toBe(0);
      expect(innerCount(rpc, 'totalSupply')).toBe(1);
    } finally {
      await rpc.close();
    }
  });

  it('caches memecoin when totalSupply succeeds with 0n', async () => {
    const rpc = await FakeRpc.start();
    try {
      const ports = createViemStructurePorts({
        chains: [{ chainId: CHAIN_A, rpcUrls: [rpc.url] }],
        launcher: { [CHAIN_A]: LAUNCHER_A },
        uAssets: { [CHAIN_A]: [UUSD] },
      });
      rpc.memecoinOf.set('2', MEMECOIN_V9);
      rpc.supplyOf.set(MEMECOIN_V9, 0n);

      expect((await ports.readTotalSupplies(CHAIN_A, [2n])).get('2')).toBe(0n);
      rpc.calls.length = 0;
      expect((await ports.readTotalSupplies(CHAIN_A, [2n])).get('2')).toBe(0n);
      expect(innerCount(rpc, 'getMemeverseByVerseId')).toBe(0);
      expect(innerCount(rpc, 'totalSupply')).toBe(1);
    } finally {
      await rpc.close();
    }
  });

  it('deduplicates repeated verseIds and batches cached and uncached entries in one totalSupply multicall', async () => {
    const rpc = await FakeRpc.start();
    try {
      const ports = createViemStructurePorts({
        chains: [{ chainId: CHAIN_A, rpcUrls: [rpc.url] }],
        launcher: { [CHAIN_A]: LAUNCHER_A },
        uAssets: { [CHAIN_A]: [UUSD] },
      });
      rpc.memecoinOf.set('1', MEMECOIN_V7);
      rpc.memecoinOf.set('2', MEMECOIN_V9);
      rpc.supplyOf.set(MEMECOIN_V7, 10n);
      rpc.supplyOf.set(MEMECOIN_V9, 20n);

      const warm = await ports.readTotalSupplies(CHAIN_A, [1n, 1n]);
      expect(warm.get('1')).toBe(10n);
      expect(innerCount(rpc, 'getMemeverseByVerseId')).toBe(1);
      expect(innerCount(rpc, 'totalSupply')).toBe(1);

      rpc.calls.length = 0;
      const mixed = await ports.readTotalSupplies(CHAIN_A, [1n, 2n, 1n, 2n]);
      expect(mixed.get('1')).toBe(10n);
      expect(mixed.get('2')).toBe(20n);
      expect(rpc.calls.length).toBe(2);
      expect(innerCount(rpc, 'getMemeverseByVerseId')).toBe(1);
      expect(innerCount(rpc, 'totalSupply')).toBe(2);
    } finally {
      await rpc.close();
    }
  });

  it('never caches failed resolution, zero address, or failed initial totalSupply', async () => {
    const rpc = await FakeRpc.start();
    try {
      const ports = createViemStructurePorts({
        chains: [{ chainId: CHAIN_A, rpcUrls: [rpc.url] }],
        launcher: { [CHAIN_A]: LAUNCHER_A },
        uAssets: { [CHAIN_A]: [UUSD] },
      });

      // Missing/failed getMemeverseByVerseId is omitted and not cached.
      const missing = await ports.readTotalSupplies(CHAIN_A, [3n]);
      expect(missing.has('3')).toBe(false);
      expect(innerCount(rpc, 'getMemeverseByVerseId')).toBe(1);
      expect(innerCount(rpc, 'totalSupply')).toBe(0);

      // ZERO_ADDRESS is omitted and not cached.
      rpc.memecoinOf.set('3', ZERO_ADDRESS);
      rpc.calls.length = 0;
      const zeroAddr = await ports.readTotalSupplies(CHAIN_A, [3n]);
      expect(zeroAddr.has('3')).toBe(false);
      expect(innerCount(rpc, 'getMemeverseByVerseId')).toBe(1);
      expect(innerCount(rpc, 'totalSupply')).toBe(0);

      // Failed initial totalSupply returns null and does not populate the cache.
      rpc.memecoinOf.set('3', MEMECOIN_V9);
      rpc.supplyOf.set(MEMECOIN_V9, 'FAIL');
      rpc.calls.length = 0;
      const failedSupply = await ports.readTotalSupplies(CHAIN_A, [3n]);
      expect(failedSupply.get('3')).toBeNull();
      expect(innerCount(rpc, 'getMemeverseByVerseId')).toBe(1);
      expect(innerCount(rpc, 'totalSupply')).toBe(1);

      // Recovery re-resolves getMemeverseByVerseId once, then caches on success.
      rpc.supplyOf.set(MEMECOIN_V9, 777n);
      rpc.calls.length = 0;
      const recovered = await ports.readTotalSupplies(CHAIN_A, [3n]);
      expect(recovered.get('3')).toBe(777n);
      expect(innerCount(rpc, 'getMemeverseByVerseId')).toBe(1);
      expect(innerCount(rpc, 'totalSupply')).toBe(1);

      rpc.calls.length = 0;
      const cached = await ports.readTotalSupplies(CHAIN_A, [3n]);
      expect(cached.get('3')).toBe(777n);
      expect(innerCount(rpc, 'getMemeverseByVerseId')).toBe(0);
      expect(innerCount(rpc, 'totalSupply')).toBe(1);
    } finally {
      await rpc.close();
    }
  });

  it('returns null without dropping the cache when a subsequent totalSupply read fails', async () => {
    const rpc = await FakeRpc.start();
    try {
      const ports = createViemStructurePorts({
        chains: [{ chainId: CHAIN_A, rpcUrls: [rpc.url] }],
        launcher: { [CHAIN_A]: LAUNCHER_A },
        uAssets: { [CHAIN_A]: [UUSD] },
      });
      rpc.memecoinOf.set('5', MEMECOIN_V7);
      rpc.supplyOf.set(MEMECOIN_V7, 50n);
      expect((await ports.readTotalSupplies(CHAIN_A, [5n])).get('5')).toBe(50n);

      rpc.supplyOf.set(MEMECOIN_V7, 'FAIL');
      rpc.calls.length = 0;
      expect((await ports.readTotalSupplies(CHAIN_A, [5n])).get('5')).toBeNull();
      expect(innerCount(rpc, 'getMemeverseByVerseId')).toBe(0);
      expect(innerCount(rpc, 'totalSupply')).toBe(1);

      rpc.supplyOf.set(MEMECOIN_V7, 75n);
      rpc.calls.length = 0;
      expect((await ports.readTotalSupplies(CHAIN_A, [5n])).get('5')).toBe(75n);
      expect(innerCount(rpc, 'getMemeverseByVerseId')).toBe(0);
      expect(innerCount(rpc, 'totalSupply')).toBe(1);
    } finally {
      await rpc.close();
    }
  });

  it('isolates cached memecoins per chainId for the same verseId', async () => {
    const rpc = await FakeRpc.start();
    try {
      const ports = createViemStructurePorts({
        chains: [
          { chainId: CHAIN_A, rpcUrls: [rpc.url] },
          { chainId: CHAIN_B, rpcUrls: [rpc.url] },
        ],
        launcher: {
          [CHAIN_A]: LAUNCHER_A,
          [CHAIN_B]: LAUNCHER_B,
        },
        uAssets: {
          [CHAIN_A]: [UUSD],
          [CHAIN_B]: [UUSD],
        },
      });
      rpc.memecoinByLauncher.set(`${LAUNCHER_A.toLowerCase()}:24`, MEMECOIN_V9);
      rpc.memecoinByLauncher.set(`${LAUNCHER_B.toLowerCase()}:24`, MEMECOIN_V7);
      rpc.supplyOf.set(MEMECOIN_V9, 900n);
      rpc.supplyOf.set(MEMECOIN_V7, 700n);

      expect((await ports.readTotalSupplies(CHAIN_A, [24n])).get('24')).toBe(900n);
      expect((await ports.readTotalSupplies(CHAIN_B, [24n])).get('24')).toBe(700n);
      expect(innerCount(rpc, 'getMemeverseByVerseId')).toBe(2);

      rpc.calls.length = 0;
      expect((await ports.readTotalSupplies(CHAIN_A, [24n])).get('24')).toBe(900n);
      expect((await ports.readTotalSupplies(CHAIN_B, [24n])).get('24')).toBe(700n);
      expect(innerCount(rpc, 'getMemeverseByVerseId')).toBe(0);
      expect(innerCount(rpc, 'totalSupply')).toBe(2);
    } finally {
      await rpc.close();
    }
  });
});
