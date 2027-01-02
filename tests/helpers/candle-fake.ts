import { encodeAbiParameters } from 'viem';

import {
  POOL_AUTHORIZED_TOPIC,
  POOL_INITIALIZED_TOPIC,
  SWAP_TOPIC,
} from '../../src/candles/abi.ts';
import type {
  BlockHeader,
  PoolAuthorizedEvent,
  PoolInitializedEvent,
  RawRpcLog,
} from '../../src/candles/types.ts';
import type { CandleRpc, LogFilter, RpcBudgetSnapshot } from '../../src/candles/rpc.ts';
import { createRpcBudgetCounter } from '../../src/candles/rpc.ts';

export const ZERO_ADDRESS = '0x0000000000000000000000000000000000000000';

export function hashOfNumber(n: bigint, salt = 0): string {
  return `0x${(n + BigInt(salt) * 1_000_000n).toString(16).padStart(64, '0')}`;
}

export function makeBlock(
  number: bigint,
  timestamp: bigint,
  parentHash: string,
  hash?: string,
): BlockHeader {
  return {
    number,
    timestamp,
    parentHash,
    hash: hash ?? hashOfNumber(number),
  };
}

function padAddress(address: string): string {
  const clean = address.toLowerCase().replace(/^0x/, '');
  return `0x${clean.padStart(64, '0')}`;
}

export function swapLog(input: {
  poolId: string;
  blockNumber: bigint;
  blockHash: string;
  logIndex: number;
  amount0: bigint;
  amount1: bigint;
  sqrtPriceX96: bigint;
  liquidity?: bigint;
  tick?: number;
  fee?: number;
  address?: string;
}): RawRpcLog {
  const data = encodeAbiParameters(
    [
      { type: 'int128' },
      { type: 'int128' },
      { type: 'uint160' },
      { type: 'uint128' },
      { type: 'int24' },
      { type: 'uint24' },
    ],
    [
      input.amount0,
      input.amount1,
      input.sqrtPriceX96,
      input.liquidity ?? 1_000n,
      input.tick ?? 0,
      input.fee ?? 3000,
    ],
  );
  return {
    address: (input.address ?? '0xfb3e0c6f74eb1a21cc1da29aec80d2dfe6c9a317').toLowerCase(),
    topics: [SWAP_TOPIC.toLowerCase(), input.poolId.toLowerCase(), padAddress(ZERO_ADDRESS)],
    data,
    blockNumber: input.blockNumber,
    blockHash: input.blockHash.toLowerCase(),
    logIndex: input.logIndex,
    transactionHash: hashOfNumber(input.blockNumber, input.logIndex + 1),
  };
}

export function poolInitializedLog(input: {
  poolId: string;
  liquidityToken: string;
  currency0: string;
  currency1: string;
  dynamicFeeDisabled?: boolean;
  blockNumber: bigint;
  blockHash: string;
  logIndex: number;
  hook: string;
}): RawRpcLog {
  return {
    address: input.hook.toLowerCase(),
    topics: [
      POOL_INITIALIZED_TOPIC.toLowerCase(),
      input.poolId.toLowerCase(),
      padAddress(input.liquidityToken),
      padAddress(input.currency0),
    ],
    data: encodeAbiParameters(
      [{ type: 'address' }, { type: 'bool' }],
      [input.currency1 as `0x${string}`, input.dynamicFeeDisabled === true],
    ),
    blockNumber: input.blockNumber,
    blockHash: input.blockHash.toLowerCase(),
    logIndex: input.logIndex,
    transactionHash: hashOfNumber(input.blockNumber, input.logIndex + 1),
  };
}

export function poolAuthorizedLog(input: {
  poolId: string;
  startPriceX96: bigint;
  blockNumber: bigint;
  blockHash: string;
  logIndex: number;
  hook: string;
}): RawRpcLog {
  return {
    address: input.hook.toLowerCase(),
    topics: [POOL_AUTHORIZED_TOPIC.toLowerCase(), input.poolId.toLowerCase()],
    data: encodeAbiParameters([{ type: 'uint160' }], [input.startPriceX96]),
    blockNumber: input.blockNumber,
    blockHash: input.blockHash.toLowerCase(),
    logIndex: input.logIndex,
    transactionHash: hashOfNumber(input.blockNumber, input.logIndex + 1),
  };
}

export function poolInitializedEvent(
  input: Parameters<typeof poolInitializedLog>[0],
): PoolInitializedEvent {
  return {
    poolId: input.poolId.toLowerCase(),
    liquidityToken: input.liquidityToken.toLowerCase(),
    currency0: input.currency0.toLowerCase(),
    currency1: input.currency1.toLowerCase(),
    dynamicFeeDisabled: input.dynamicFeeDisabled === true,
    blockNumber: input.blockNumber,
    blockHash: input.blockHash.toLowerCase(),
    logIndex: input.logIndex,
  };
}

export function poolAuthorizedEvent(
  input: Parameters<typeof poolAuthorizedLog>[0],
): PoolAuthorizedEvent {
  return {
    poolId: input.poolId.toLowerCase(),
    startPriceX96: input.startPriceX96,
    blockNumber: input.blockNumber,
    blockHash: input.blockHash.toLowerCase(),
    logIndex: input.logIndex,
  };
}

type TopicValue = string | readonly string[] | null | undefined;

function topicMatches(
  filterValue: TopicValue,
  logTopics: readonly string[],
  position: number,
): boolean {
  const value = logTopics[position];
  if (value === undefined) return filterValue === null || filterValue === undefined;
  if (filterValue === null) return true;
  if (filterValue === undefined) return true;
  if (typeof filterValue === 'string') return value.toLowerCase() === filterValue.toLowerCase();
  return filterValue.some((candidate) => candidate.toLowerCase() === value.toLowerCase());
}

export class FakeRpc implements CandleRpc {
  chainId: number;
  blocks = new Map<bigint, BlockHeader>();
  logs: RawRpcLog[] = [];
  latestNumber: bigint;
  finalized:
    | { kind: 'header'; blockNumber: bigint }
    | { kind: 'latest' }
    | { kind: 'error' }
    | null = null;
  maxRange: bigint | null = null;
  failLogsFromBlock: bigint | null = null;
  getLogsCalls: Array<LogFilter> = [];
  private counter = createRpcBudgetCounter();

  constructor(chainId: number) {
    this.chainId = chainId;
    this.latestNumber = 0n;
  }

  setChain(blocks: readonly BlockHeader[]): void {
    this.blocks.clear();
    for (const block of blocks) this.blocks.set(block.number, block);
    this.latestNumber = blocks.reduce(
      (max, block) => (block.number > max ? block.number : max),
      0n,
    );
  }

  async getBlockNumber(): Promise<bigint> {
    this.counter.count('eth_blockNumber');
    return this.latestNumber;
  }

  async getBlockHeader(block: bigint | 'latest' | 'finalized'): Promise<BlockHeader | null> {
    this.counter.count('eth_getBlockByNumber');
    if (typeof block === 'bigint') return this.blocks.get(block) ?? null;
    if (block === 'latest') return this.blocks.get(this.latestNumber) ?? null;
    if (this.finalized === null) return null;
    if (this.finalized.kind === 'error') throw new Error('finalized tag unsupported');
    if (this.finalized.kind === 'latest') return this.blocks.get(this.latestNumber) ?? null;
    return this.blocks.get(this.finalized.blockNumber) ?? null;
  }

  async getLogs(filter: LogFilter): Promise<RawRpcLog[]> {
    this.counter.count('eth_getLogs');
    this.getLogsCalls.push(filter);
    const from = filter.fromBlock ?? 0n;
    const to = filter.toBlock ?? this.latestNumber;
    if (this.failLogsFromBlock !== null && from >= this.failLogsFromBlock) {
      throw new Error('injected RPC outage');
    }
    if (this.maxRange !== null && to - from + 1n > this.maxRange) {
      throw new Error('block range is too large');
    }
    return this.logs.filter((log) => {
      if (log.blockNumber < from || log.blockNumber > to) return false;
      if (
        filter.address !== undefined &&
        log.address.toLowerCase() !== filter.address.toLowerCase()
      ) {
        return false;
      }
      const topics = filter.topics ?? [];
      for (let i = 0; i < topics.length; i += 1) {
        const topic = topics[i];
        if (topic === undefined) continue;
        if (!topicMatches(topic, log.topics, i)) return false;
      }
      return true;
    });
  }

  async call(): Promise<string> {
    this.counter.count('eth_call');
    throw new Error('eth_call not configured');
  }

  budget(): RpcBudgetSnapshot {
    return this.counter.snapshot();
  }
}
