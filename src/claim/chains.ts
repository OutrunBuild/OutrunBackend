export type ClaimEnvironment = 'testnet' | 'mainnet';
export type ClaimChainKey = 'ethereum' | 'base' | 'bsc';
export type ClaimChainStatus = 'active' | 'paused' | 'not_started' | 'ended' | 'unavailable';
export type EvmAddress = `0x${string}`;

export type ChainIdMap = Readonly<Record<ClaimChainKey, number | null>>;

// The runtime instance only serves testnet; mainnet definitions exist so the
// same configuration model is exercised by tests before the production launch.
export const ENVIRONMENT_CHAINS: Readonly<Record<ClaimEnvironment, ChainIdMap>> = {
  testnet: { ethereum: 11155111, base: 84532, bsc: null },
  mainnet: { ethereum: 1, bsc: 56, base: 8453 },
};

export const CHAIN_DISPLAY_NAMES: Readonly<
  Record<ClaimEnvironment, Readonly<Record<ClaimChainKey, string>>>
> = {
  testnet: { ethereum: 'Ethereum Sepolia', base: 'Base Sepolia', bsc: 'BNB Chain' },
  mainnet: { ethereum: 'Ethereum', bsc: 'BNB Chain', base: 'Base' },
};

export const CHAIN_KEY_ORDER: readonly ClaimChainKey[] = ['ethereum', 'base', 'bsc'];

export function resolveChainId(environment: ClaimEnvironment, key: ClaimChainKey): number | null {
  return ENVIRONMENT_CHAINS[environment][key];
}

export function chainStatus(
  nowSeconds: number,
  paused: boolean,
  startTime: number,
  endTime: number,
): ClaimChainStatus {
  if (paused) return 'paused';
  if (startTime !== 0 && nowSeconds < startTime) return 'not_started';
  if (endTime !== 0 && nowSeconds > endTime) return 'ended';
  return 'active';
}

/** Priority: active > paused > not_started > ended > unavailable. */
export function campaignStatus(statuses: readonly ClaimChainStatus[]): ClaimChainStatus {
  if (statuses.includes('active')) return 'active';
  if (statuses.includes('paused')) return 'paused';
  if (statuses.includes('not_started')) return 'not_started';
  if (statuses.includes('ended')) return 'ended';
  return 'unavailable';
}

export function defaultTargetChainId(
  environment: ClaimEnvironment,
  primaryChain: string,
  enabledChainIds: readonly number[],
): number | null {
  const primaryKey = CHAIN_KEY_ORDER.find((key) => key === primaryChain);
  if (primaryKey !== undefined) {
    const mapped = resolveChainId(environment, primaryKey);
    if (mapped !== null && enabledChainIds.includes(mapped)) return mapped;
  }
  for (const key of CHAIN_KEY_ORDER) {
    const mapped = resolveChainId(environment, key);
    if (mapped !== null && enabledChainIds.includes(mapped)) return mapped;
  }
  return null;
}
