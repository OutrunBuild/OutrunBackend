import { erc20Abi, type Address, type PublicClient } from 'viem';

import { createOutrunClient } from '../../rpc.ts';

import type { BalanceReadMap, TreasuryBalanceReader, ViemTreasuryBalanceOptions } from './types.ts';

const TREASURY_MULTICALL_MAX_CALLS = 60;
const TREASURY_FALLBACK_CONCURRENCY = 4;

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

  const readBalances: TreasuryBalanceReader['readBalances'] = async (chainId, holder, tokens) => {
    const out: BalanceReadMap = new Map();
    if (tokens.length === 0) return out;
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
  };

  return {
    readBalances,
    async readBalancesBatch(chainId, requests) {
      const outputs: BalanceReadMap[] = requests.map(() => new Map());
      if (requests.length === 0) return outputs;

      type FlatCall = {
        requestIndex: number;
        holder: Address;
        tokenAddress: Address;
        tokenKey: string;
      };
      const calls: FlatCall[] = [];
      requests.forEach((request, requestIndex) => {
        for (const token of request.tokens) {
          calls.push({
            requestIndex,
            holder: request.holder,
            tokenAddress: token.address,
            tokenKey: token.address.toLowerCase(),
          });
        }
      });
      if (calls.length === 0) return outputs;

      const client = clientFor(chainId);
      for (let offset = 0; offset < calls.length; offset += TREASURY_MULTICALL_MAX_CALLS) {
        const chunk = calls.slice(offset, offset + TREASURY_MULTICALL_MAX_CALLS);
        try {
          const results = (await client.multicall({
            contracts: chunk.map((call) => ({
              address: call.tokenAddress,
              abi: erc20Abi,
              functionName: 'balanceOf',
              args: [call.holder],
            })),
            allowFailure: true,
          })) as unknown as Array<
            { status: 'success'; result: bigint } | { status: 'failure'; result: null }
          >;
          chunk.forEach((call, index) => {
            const entry = results[index]!;
            outputs[call.requestIndex]!.set(
              call.tokenKey,
              entry.status === 'success' ? entry.result : null,
            );
          });
        } catch {
          const affectedIndices = [...new Set(chunk.map((call) => call.requestIndex))];
          let cursor = 0;
          const workerCount = Math.min(TREASURY_FALLBACK_CONCURRENCY, affectedIndices.length);
          await Promise.all(
            Array.from({ length: workerCount }, async () => {
              while (cursor < affectedIndices.length) {
                const index = cursor;
                cursor += 1;
                const requestIndex = affectedIndices[index]!;
                const request = requests[requestIndex]!;
                try {
                  const single = await readBalances(chainId, request.holder, request.tokens);
                  for (const [key, value] of single) {
                    outputs[requestIndex]!.set(key, value);
                  }
                } catch {
                  for (const token of request.tokens) {
                    outputs[requestIndex]!.set(token.address.toLowerCase(), null);
                  }
                }
              }
            }),
          );
        }
      }
      return outputs;
    },
  };
}
