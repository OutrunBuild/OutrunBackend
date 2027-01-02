import { decodeEventLog, parseAbi, toEventSelector, toFunctionSelector } from 'viem';

import type {
  DecodedSwapLog,
  PoolAuthorizedEvent,
  PoolInitializedEvent,
  RawRpcLog,
} from './types.ts';

export const POOL_MANAGER_ABI = parseAbi([
  'event Swap(bytes32 indexed id, address indexed sender, int128 amount0, int128 amount1, uint160 sqrtPriceX96, uint128 liquidity, int24 tick, uint24 fee)',
]);

export const HOOK_ABI = parseAbi([
  'event PoolInitialized(bytes32 indexed poolId, address indexed liquidityToken, address indexed currency0, address currency1, bool dynamicFeeDisabled)',
  'event PoolInitializationAuthorized(bytes32 indexed poolId, uint160 startPriceX96)',
]);

export const LAUNCHER_ABI = parseAbi([
  'function getVerseIdByMemecoin(address memecoin) view returns (uint256 verseId)',
  'function getMemeverseByVerseId(uint256 verseId) view returns ((string name, string symbol, string uri, string desc, address uAsset, uint8 currentStage, bool flashGenesis, address memecoin, address pol, address yieldVault, address governor, address incentivizer, uint128 endTime, uint128 unlockTime, uint32[] omnichainIds))',
]);

export const ERC20_DECIMALS_ABI = parseAbi(['function decimals() view returns (uint8)']);

export const SWAP_TOPIC = toEventSelector(
  'Swap(bytes32,address,int128,int128,uint160,uint128,int24,uint24)',
);
export const POOL_INITIALIZED_TOPIC = toEventSelector(
  'PoolInitialized(bytes32,address,address,address,bool)',
);
export const POOL_AUTHORIZED_TOPIC = toEventSelector(
  'PoolInitializationAuthorized(bytes32,uint160)',
);

export const GET_VERSE_ID_BY_MEMECOIN_SELECTOR = toFunctionSelector(
  'getVerseIdByMemecoin(address)',
);
export const GET_MEMEVERSE_BY_VERSE_ID_SELECTOR = toFunctionSelector(
  'getMemeverseByVerseId(uint256)',
);
export const DECIMALS_SELECTOR = toFunctionSelector('decimals()');

function hexQuantity(value: string): bigint {
  return BigInt(value);
}

function normalizeLog(log: RawRpcLog): {
  blockNumber: bigint;
  blockHash: string | null;
  logIndex: number;
} {
  return {
    blockNumber: log.blockNumber,
    blockHash: log.blockHash,
    logIndex: log.logIndex,
  };
}

export function decodeSwapLog(chainId: number, log: RawRpcLog): DecodedSwapLog | null {
  if (log.topics.length < 3) return null;
  if (log.topics[0]?.toLowerCase() !== SWAP_TOPIC.toLowerCase()) return null;
  let decoded: ReturnType<typeof decodeEventLog<typeof POOL_MANAGER_ABI, 'Swap'>>;
  try {
    decoded = decodeEventLog({
      abi: POOL_MANAGER_ABI,
      eventName: 'Swap',
      topics: log.topics as [`0x${string}`, ...`0x${string}`[]],
      data: log.data as `0x${string}`,
    });
  } catch {
    return null;
  }
  const { blockNumber, blockHash, logIndex } = normalizeLog(log);
  if (blockHash === null) return null;
  const args = decoded.args;
  return {
    chainId,
    poolId: String(args.id).toLowerCase(),
    amount0: BigInt(args.amount0),
    amount1: BigInt(args.amount1),
    sqrtPriceX96: BigInt(args.sqrtPriceX96),
    liquidity: BigInt(args.liquidity),
    tick: Number(args.tick),
    fee: Number(args.fee),
    blockNumber,
    blockHash: blockHash.toLowerCase(),
    logIndex,
    transactionHash: log.transactionHash === null ? null : log.transactionHash.toLowerCase(),
  };
}

export function decodePoolInitializedLog(log: RawRpcLog): PoolInitializedEvent | null {
  if (log.topics.length < 4) return null;
  if (log.topics[0]?.toLowerCase() !== POOL_INITIALIZED_TOPIC.toLowerCase()) return null;
  let decoded: ReturnType<typeof decodeEventLog<typeof HOOK_ABI, 'PoolInitialized'>>;
  try {
    decoded = decodeEventLog({
      abi: HOOK_ABI,
      eventName: 'PoolInitialized',
      topics: log.topics as [`0x${string}`, ...`0x${string}`[]],
      data: log.data as `0x${string}`,
    });
  } catch {
    return null;
  }
  const { blockNumber, blockHash, logIndex } = normalizeLog(log);
  if (blockHash === null) return null;
  const args = decoded.args;
  return {
    poolId: String(args.poolId).toLowerCase(),
    liquidityToken: String(args.liquidityToken).toLowerCase(),
    currency0: String(args.currency0).toLowerCase(),
    currency1: String(args.currency1).toLowerCase(),
    dynamicFeeDisabled: Boolean(args.dynamicFeeDisabled),
    blockNumber,
    blockHash: blockHash.toLowerCase(),
    logIndex,
  };
}

export function decodePoolAuthorizedLog(log: RawRpcLog): PoolAuthorizedEvent | null {
  if (log.topics.length < 2) return null;
  if (log.topics[0]?.toLowerCase() !== POOL_AUTHORIZED_TOPIC.toLowerCase()) return null;
  let decoded: ReturnType<typeof decodeEventLog<typeof HOOK_ABI, 'PoolInitializationAuthorized'>>;
  try {
    decoded = decodeEventLog({
      abi: HOOK_ABI,
      eventName: 'PoolInitializationAuthorized',
      topics: log.topics as [`0x${string}`, ...`0x${string}`[]],
      data: log.data as `0x${string}`,
    });
  } catch {
    return null;
  }
  const { blockNumber, blockHash, logIndex } = normalizeLog(log);
  if (blockHash === null) return null;
  const args = decoded.args;
  return {
    poolId: String(args.poolId).toLowerCase(),
    startPriceX96: BigInt(args.startPriceX96),
    blockNumber,
    blockHash: blockHash.toLowerCase(),
    logIndex,
  };
}

/** Parse `eth_call` return bytes for a single uint256. */
export function decodeUint256(hex: string): bigint {
  if (!/^0x[0-9a-fA-F]*$/.test(hex) || hex.length < 3) {
    throw new Error('invalid uint256 return data');
  }
  return BigInt(hex);
}

export type LauncherVerse = {
  uAsset: string;
  memecoin: string;
};

/** Decode `getMemeverseByVerseId` tuple return. */
export function decodeMemeverseReturn(hex: string): LauncherVerse {
  const bytes = hex.startsWith('0x') ? hex.slice(2) : hex;
  if (bytes.length < 64 * 9) {
    throw new Error('memeverse return data is too short');
  }
  // The function returns one dynamic tuple, so the top-level encoding starts
  // with the tuple's byte offset (word 0 = 0x20 in practice). Inside the tuple
  // word 4 is uAsset and word 7 is memecoin:
  //   name(0), symbol(1), uri(2), desc(3), uAsset(4), stage(5), flashGenesis(6), memecoin(7)
  const word = (index: number): string => bytes.slice(index * 64, index * 64 + 64);
  let tupleOffset: number;
  try {
    tupleOffset = Number(BigInt(`0x${word(0)}`));
  } catch {
    throw new Error('memeverse return data has an invalid tuple offset');
  }
  if (
    !Number.isSafeInteger(tupleOffset) ||
    tupleOffset < 32 ||
    tupleOffset % 32 !== 0 ||
    (tupleOffset / 32 + 8) * 64 > bytes.length
  ) {
    throw new Error('memeverse return data has an invalid tuple offset');
  }
  const start = tupleOffset / 32;
  const uAsset = `0x${word(start + 4).slice(24)}`.toLowerCase();
  const memecoin = `0x${word(start + 7).slice(24)}`.toLowerCase();
  return { uAsset, memecoin };
}

export function encodeGetVerseIdCall(address: string): string {
  const clean = address.toLowerCase().replace(/^0x/, '').padStart(64, '0');
  return `${GET_VERSE_ID_BY_MEMECOIN_SELECTOR}${clean}`;
}

export function encodeGetMemeverseCall(verseId: bigint): string {
  const encoded = verseId.toString(16).padStart(64, '0');
  return `${GET_MEMEVERSE_BY_VERSE_ID_SELECTOR}${encoded}`;
}

export function encodeDecimalsCall(): string {
  return DECIMALS_SELECTOR;
}

export function normalizeHexHash(value: string): string {
  const lower = value.toLowerCase();
  if (!/^0x[0-9a-f]{64}$/.test(lower)) throw new Error('invalid block hash');
  return lower;
}

export function normalizeHexAddress(value: string): string {
  const lower = value.toLowerCase();
  if (!/^0x[0-9a-f]{40}$/.test(lower)) throw new Error('invalid address');
  return lower;
}

export function normalizePoolId(value: string): string {
  const lower = value.toLowerCase();
  if (!/^0x[0-9a-f]{64}$/.test(lower)) throw new Error('invalid pool id');
  return lower;
}

export function hexQuantityToBigInt(value: string): bigint {
  return hexQuantity(value);
}

export type DecodedLogKind = 'swap' | 'poolInitialized' | 'poolAuthorized' | 'unknown';

export function classifyLog(log: RawRpcLog): DecodedLogKind {
  const topic = log.topics[0]?.toLowerCase();
  if (topic === SWAP_TOPIC.toLowerCase()) return 'swap';
  if (topic === POOL_INITIALIZED_TOPIC.toLowerCase()) return 'poolInitialized';
  if (topic === POOL_AUTHORIZED_TOPIC.toLowerCase()) return 'poolAuthorized';
  return 'unknown';
}
