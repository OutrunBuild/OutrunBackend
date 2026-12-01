// One chain/client shape for every Outrun RPC reader. Structure and treasury
// both need the canonical multicall3 deployment; the USD snapshot reader needs
// the same chain shape without multicall3 (it only reads one aggregator).
import { createPublicClient, defineChain, http, type Address, type Chain, type PublicClient } from 'viem';

/** The canonical multicall3 deployment shared by every supported chain. */
export const CANONICAL_MULTICALL3: Address = '0xca11bde05977b3631167028862be2a173976ca11';

export type OutrunChainOptions = {
  /** Chain display name; defaults to `outrun-${chainId}`. */
  name?: string;
  /** Include the canonical multicall3 deployment; defaults to true. */
  multicall3?: boolean;
};

/** Build the chain descriptor every Outrun RPC client uses. */
export function outrunChain(
  chainId: number,
  rpcUrl: string,
  options: OutrunChainOptions = {},
): Chain {
  const base = {
    id: chainId,
    name: options.name ?? `outrun-${chainId}`,
    nativeCurrency: { name: 'Ether', symbol: 'ETH', decimals: 18 },
    rpcUrls: { default: { http: [rpcUrl] } },
  };
  if (options.multicall3 === false) return defineChain(base);
  return defineChain({ ...base, contracts: { multicall3: { address: CANONICAL_MULTICALL3 } } });
}

/** One public client per chain; callers keep their own map/cache. */
export function createOutrunClient(
  chainId: number,
  rpcUrl: string,
  options: OutrunChainOptions = {},
): PublicClient {
  return createPublicClient({
    chain: outrunChain(chainId, rpcUrl, options),
    transport: http(rpcUrl),
  });
}
