import { erc20Abi, type PublicClient } from 'viem';

import { createOutrunClient } from '../../rpc.ts';

import type { TreasuryBalanceReader, ViemTreasuryBalanceOptions } from './types.ts';

// ---------------------------------------------------------------------------
// viem implementation of the balance port
// ---------------------------------------------------------------------------

/** Build the lane's RPC port from viem public clients over per-chain HTTP RPC. */
export function createViemTreasuryBalanceReader(
  options: ViemTreasuryBalanceOptions,
): TreasuryBalanceReader {
  const clients = new Map<number, PublicClient>();
  for (const { chainId, rpcUrls } of options.chains) {
    clients.set(chainId, createOutrunClient(chainId, rpcUrls));
  }
  const clientFor = (chainId: number): PublicClient => {
    const client = clients.get(chainId);
    if (client === undefined) throw new Error(`no RPC client configured for chain ${chainId}`);
    return client;
  };

  return {
    async readBalances(chainId, holder, tokens) {
      const out = new Map<string, bigint | null>();
      if (tokens.length === 0) return out;
      // One multicall for the whole subset; per-token failures stay isolated.
      const results = (await clientFor(chainId).multicall({
        contracts: tokens.map((token) => ({
          address: token.address,
          abi: erc20Abi,
          functionName: 'balanceOf',
          args: [holder],
        })),
        allowFailure: true,
      })) as unknown as Array<
        { status: 'success'; result: bigint } | { status: 'failure'; result: null }
      >;
      tokens.forEach((token, index) => {
        const entry = results[index]!;
        out.set(token.address.toLowerCase(), entry.status === 'success' ? entry.result : null);
      });
      return out;
    },
  };
}
