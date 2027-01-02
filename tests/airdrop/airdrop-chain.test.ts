import {
  decodeFunctionData,
  encodeFunctionResult,
  parseAbi,
  toFunctionSelector,
  type Hex,
} from 'viem';
import { afterEach, describe, expect, it, vi } from 'vitest';

import {
  MULTICALL3_ADDRESS,
  createViemChainReader,
  isBlockRangeLimitError,
  isPrunedHistoryError,
} from '../../src/airdrop/chain.ts';
import type { EvmAddress } from '../../src/airdrop/chains.ts';
import {
  BASE_CREDIT,
  BASE_DISTRIBUTOR,
  ETH_CREDIT,
  ETH_DISTRIBUTOR,
} from '../helpers/airdrop-fixtures.ts';

const DISTRIBUTOR_ABI = parseAbi([
  'function paused() view returns (bool)',
  'function claimed(uint256 campaignId, address account) view returns (uint256)',
  'function usedVoucher(uint256 poolId, bytes32 voucherId) view returns (bool)',
  'function getMerkleCampaign(uint256 campaignId) view returns (address credit, uint64 startTime, bool requireSigner, bool paused, address signer, uint64 endTime, bytes32 merkleRoot, uint256 cap, uint256 minted)',
  'function getVoucherPool(uint256 poolId) view returns (address credit, uint64 startTime, bool paused, address signer, uint64 endTime, uint256 cap, uint256 minted, uint256 maxClaimAmount)',
]);

const CREDIT_ABI = parseAbi([
  'function symbol() view returns (string)',
  'function decimals() view returns (uint8)',
  'function mintCap(address minter) view returns (uint256)',
]);

const MULTICALL3_ABI = parseAbi([
  'function aggregate3((address target, bool allowFailure, bytes callData)[] calls) payable returns ((bool success, bytes returnData)[] returnData)',
]);

const SELECTORS = new Map<string, string>();
for (const signature of [
  'paused()',
  'claimed(uint256,address)',
  'usedVoucher(uint256,bytes32)',
  'getMerkleCampaign(uint256)',
  'getVoucherPool(uint256)',
  'symbol()',
  'decimals()',
  'mintCap(address)',
]) {
  SELECTORS.set(toFunctionSelector(signature), signature.slice(0, signature.indexOf('(')));
}

interface RpcRequest {
  method: string;
  params: unknown[];
  url: string;
  signal?: AbortSignal | null | undefined;
}

type Handler = (request: RpcRequest) => Response | Promise<Response>;

let handler: Handler = () => new Response('unexpected', { status: 500 });
let requests: RpcRequest[] = [];

function jsonResponse(id: number, result: unknown): Response {
  return new Response(JSON.stringify({ jsonrpc: '2.0', id, result }), {
    status: 200,
    headers: { 'content-type': 'application/json' },
  });
}

function errorResponse(id: number, code: number, message: string): Response {
  return new Response(JSON.stringify({ jsonrpc: '2.0', id, error: { code, message } }), {
    status: 200,
    headers: { 'content-type': 'application/json' },
  });
}

function installFetch(next: Handler): void {
  handler = next;
  requests = [];
  vi.stubGlobal('fetch', async (input: string | URL | { url: string }, init?: RequestInit) => {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
    const body = JSON.parse(String(init?.body)) as {
      id: number;
      method: string;
      params: unknown[];
    };
    const request: RpcRequest = {
      method: body.method,
      params: body.params,
      url,
      signal: init?.signal,
    };
    requests.push(request);
    return await handler(request);
  });
}

function reader(
  overrides: { finalityConfirmations?: number; rpcRetryCount?: number; rpcTimeoutMs?: number } = {},
) {
  return createViemChainReader({
    chainId: 11155111,
    rpcUrl: 'https://rpc.example/secret-key-1234567890123456?apikey=secret',
    distributor: ETH_DISTRIBUTOR,
    credit: ETH_CREDIT,
    finalityConfirmations: overrides.finalityConfirmations ?? 12,
    rpcTimeoutMs: overrides.rpcTimeoutMs,
    rpcRetryCount: overrides.rpcRetryCount ?? 0,
  });
}

function ethCallHandler(contracts: Record<string, unknown>): Handler {
  return (request) => {
    if (request.method !== 'eth_call') return errorResponse(1, -32601, 'unexpected method');
    const call = request.params[0] as { to: string; data: Hex };
    const selector = call.data.slice(0, 10);
    const fn = SELECTORS.get(selector) ?? 'unknown';
    const key = `${call.to.toLowerCase()}:${fn}`;
    const value = contracts[key];
    if (value === undefined) return errorResponse(1, -32000, `no value for ${key}`);
    const abi =
      fn === 'symbol' || fn === 'decimals' || fn === 'mintCap' ? CREDIT_ABI : DISTRIBUTOR_ABI;
    const data = encodeFunctionResult({
      abi,
      functionName: fn,
      result: value,
    } as never);
    return jsonResponse(1, data);
  };
}

function callKey(to: EvmAddress, fn: string): string {
  return `${to.toLowerCase()}:${fn}`;
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('createViemChainReader reads', () => {
  it('decodes campaign, voucher pool, credit metadata and reads', async () => {
    const signer = BASE_DISTRIBUTOR;
    const merkleRoot = `0x${'ab'.repeat(32)}` as Hex;
    installFetch(
      ethCallHandler({
        [callKey(ETH_DISTRIBUTOR, 'paused')]: false,
        [callKey(ETH_DISTRIBUTOR, 'claimed')]: 5n,
        [callKey(ETH_DISTRIBUTOR, 'usedVoucher')]: true,
        [callKey(ETH_DISTRIBUTOR, 'getMerkleCampaign')]: [
          ETH_CREDIT,
          100n,
          true,
          false,
          signer,
          200n,
          merkleRoot,
          1000n,
          10n,
        ],
        [callKey(ETH_DISTRIBUTOR, 'getVoucherPool')]: [
          ETH_CREDIT,
          100n,
          false,
          signer,
          200n,
          2000n,
          20n,
          300n,
        ],
        [callKey(ETH_CREDIT, 'symbol')]: 'crUUSD',
        [callKey(ETH_CREDIT, 'decimals')]: 18,
        [callKey(ETH_CREDIT, 'mintCap')]: 500n,
      }),
    );
    const chain = reader();
    expect(await chain.readDistributorPaused()).toBe(false);
    expect(await chain.readClaimed(1n, ETH_CREDIT)).toBe(5n);
    expect(await chain.readUsedVoucher(1n, merkleRoot)).toBe(true);
    expect(await chain.readCampaign(1n)).toEqual({
      credit: ETH_CREDIT,
      startTime: 100,
      requireSigner: true,
      paused: false,
      signer,
      endTime: 200,
      merkleRoot,
      cap: 1000n,
      minted: 10n,
    });
    expect(await chain.readVoucherPool(1n)).toEqual({
      credit: ETH_CREDIT,
      startTime: 100,
      paused: false,
      signer,
      endTime: 200,
      cap: 2000n,
      minted: 20n,
      maxClaimAmount: 300n,
    });
    expect(await chain.readSymbol(ETH_CREDIT)).toBe('crUUSD');
    expect(await chain.readDecimals(ETH_CREDIT)).toBe(18);
    expect(await chain.readMintCap(ETH_CREDIT, ETH_DISTRIBUTOR)).toBe(500n);
  });

  it('returns null for unset campaigns and voucher pools', async () => {
    installFetch(
      ethCallHandler({
        [callKey(ETH_DISTRIBUTOR, 'getMerkleCampaign')]: [
          '0x0000000000000000000000000000000000000000',
          0n,
          false,
          false,
          '0x0000000000000000000000000000000000000000',
          0n,
          `0x${'00'.repeat(32)}`,
          0n,
          0n,
        ],
        [callKey(ETH_DISTRIBUTOR, 'getVoucherPool')]: [
          '0x0000000000000000000000000000000000000000',
          0n,
          false,
          '0x0000000000000000000000000000000000000000',
          0n,
          0n,
          0n,
          0n,
        ],
      }),
    );
    const chain = reader();
    expect(await chain.readCampaign(1n)).toBeNull();
    expect(await chain.readVoucherPool(1n)).toBeNull();
  });

  it('reads reachability and code', async () => {
    installFetch((request) => {
      if (request.method === 'eth_getCode') {
        const address = (request.params[0] as string).toLowerCase();
        return jsonResponse(1, address === ETH_DISTRIBUTOR ? '0x6001' : '0x');
      }
      if (request.method === 'eth_blockNumber') return jsonResponse(1, '0x64');
      return errorResponse(1, -32601, 'unexpected');
    });
    const chain = reader();
    expect(await chain.isReachable()).toBe(true);
    expect(await chain.hasCode(ETH_DISTRIBUTOR)).toBe(true);
    expect(await chain.hasCode(BASE_DISTRIBUTOR)).toBe(false);
    expect(await chain.hasCode(BASE_CREDIT)).toBe(false);
  });

  it('batches validation and config reads through Multicall3', async () => {
    const signer = BASE_DISTRIBUTOR;
    const merkleRoot = `0x${'ab'.repeat(32)}` as Hex;
    const values: Record<string, unknown> = {
      [callKey(ETH_DISTRIBUTOR, 'paused')]: false,
      [callKey(ETH_DISTRIBUTOR, 'getMerkleCampaign')]: [
        ETH_CREDIT,
        100n,
        true,
        false,
        signer,
        200n,
        merkleRoot,
        1000n,
        10n,
      ],
      [callKey(ETH_DISTRIBUTOR, 'getVoucherPool')]: [
        ETH_CREDIT,
        100n,
        false,
        signer,
        200n,
        2000n,
        20n,
        300n,
      ],
      [callKey(ETH_CREDIT, 'symbol')]: 'crUUSD',
      [callKey(ETH_CREDIT, 'decimals')]: 18,
      [callKey(ETH_CREDIT, 'mintCap')]: 500n,
    };
    installFetch((request) => {
      if (request.method !== 'eth_call') return errorResponse(1, -32601, 'unexpected method');
      const call = request.params[0] as { to: string; data: Hex };
      if (call.to.toLowerCase() !== MULTICALL3_ADDRESS) {
        return errorResponse(1, -32601, 'expected Multicall3');
      }
      const decoded = decodeFunctionData({ abi: MULTICALL3_ABI, data: call.data });
      const calls = decoded.args[0] as readonly {
        target: string;
        allowFailure: boolean;
        callData: Hex;
      }[];
      const results = calls.map((subcall) => {
        const fn = SELECTORS.get(subcall.callData.slice(0, 10)) ?? 'unknown';
        const key = `${subcall.target.toLowerCase()}:${fn}`;
        const value = values[key];
        if (value === undefined) return { success: false, returnData: '0x' as Hex };
        const abi =
          fn === 'symbol' || fn === 'decimals' || fn === 'mintCap' ? CREDIT_ABI : DISTRIBUTOR_ABI;
        return {
          success: true,
          returnData: encodeFunctionResult({ abi, functionName: fn, result: value } as never),
        };
      });
      return jsonResponse(
        1,
        encodeFunctionResult({
          abi: MULTICALL3_ABI,
          functionName: 'aggregate3',
          result: results as never,
        }),
      );
    });
    const chain = reader();
    expect(
      await chain.readValidationBundle!({
        campaignId: 1n,
        voucherPoolId: 1n,
        credit: ETH_CREDIT,
        minter: ETH_DISTRIBUTOR,
      }),
    ).toEqual({
      symbol: 'crUUSD',
      decimals: 18,
      campaign: {
        credit: ETH_CREDIT,
        startTime: 100,
        requireSigner: true,
        paused: false,
        signer,
        endTime: 200,
        merkleRoot,
        cap: 1000n,
        minted: 10n,
      },
      voucherPool: {
        credit: ETH_CREDIT,
        startTime: 100,
        paused: false,
        signer,
        endTime: 200,
        cap: 2000n,
        minted: 20n,
        maxClaimAmount: 300n,
      },
      mintCap: 500n,
      failed: {
        symbol: false,
        decimals: false,
        campaign: false,
        voucherPool: false,
        mintCap: false,
      },
    });
    expect(requests).toHaveLength(1);
    expect(await chain.readConfigState!({ campaignId: 1n, voucherPoolId: 1n })).toEqual({
      paused: false,
      campaign: {
        credit: ETH_CREDIT,
        startTime: 100,
        requireSigner: true,
        paused: false,
        signer,
        endTime: 200,
        merkleRoot,
        cap: 1000n,
        minted: 10n,
      },
      voucherPool: {
        credit: ETH_CREDIT,
        startTime: 100,
        paused: false,
        signer,
        endTime: 200,
        cap: 2000n,
        minted: 20n,
        maxClaimAmount: 300n,
      },
    });
    expect(requests).toHaveLength(2);
  });

  it('keeps successful Multicall3 legs when another leg fails', async () => {
    installFetch((request) => {
      if (request.method !== 'eth_call') return errorResponse(1, -32601, 'unexpected method');
      const call = request.params[0] as { to: string; data: Hex };
      if (call.to.toLowerCase() !== MULTICALL3_ADDRESS) {
        return errorResponse(1, -32601, 'expected Multicall3');
      }
      const decoded = decodeFunctionData({ abi: MULTICALL3_ABI, data: call.data });
      const calls = decoded.args[0] as readonly {
        target: string;
        allowFailure: boolean;
        callData: Hex;
      }[];
      const results = calls.map((subcall) => {
        const fn = SELECTORS.get(subcall.callData.slice(0, 10)) ?? 'unknown';
        if (fn !== 'symbol') return { success: false, returnData: '0x' as Hex };
        return {
          success: true,
          returnData: encodeFunctionResult({
            abi: CREDIT_ABI,
            functionName: 'symbol',
            result: 'crUUSD',
          }),
        };
      });
      return jsonResponse(
        1,
        encodeFunctionResult({
          abi: MULTICALL3_ABI,
          functionName: 'aggregate3',
          result: results as never,
        }),
      );
    });
    const state = await reader().readValidationBundle!({
      campaignId: 1n,
      voucherPoolId: 1n,
      credit: ETH_CREDIT,
      minter: ETH_DISTRIBUTOR,
    });
    expect(state.symbol).toBe('crUUSD');
    expect(state.failed).toEqual({
      symbol: false,
      decimals: true,
      campaign: true,
      voucherPool: true,
      mintCap: true,
    });
  });
});

describe('createViemChainReader finalized head and receipts', () => {
  it('uses the chain finalized head and can only lower it with extra confirmations', async () => {
    const block = (number: bigint) => ({ number: `0x${number.toString(16)}` });
    installFetch((request) => {
      if (request.method === 'eth_blockNumber') return jsonResponse(1, '0x64');
      if (request.method === 'eth_getBlockByNumber') {
        const tag = request.params[0];
        if (tag !== 'finalized') return errorResponse(1, -32601, 'unexpected block tag');
        return jsonResponse(1, block(90n));
      }
      return errorResponse(1, -32601, 'unexpected');
    });
    expect(await reader({ finalityConfirmations: 12 }).getFinalizedBlock()).toBe(88n);
    expect(requests.map((request) => request.method).sort()).toEqual([
      'eth_blockNumber',
      'eth_getBlockByNumber',
    ]);
    requests = [];
    expect(await reader({ finalityConfirmations: 0 }).getFinalizedBlock()).toBe(90n);
    expect(await reader({ finalityConfirmations: 200 }).getFinalizedBlock()).toBe(0n);
    expect(await reader({ finalityConfirmations: 100 }).getFinalizedBlock()).toBe(0n);
  });

  it('never advances past the chain finalized head', async () => {
    installFetch((request) => {
      if (request.method === 'eth_blockNumber') return jsonResponse(1, '0x64');
      if (request.method === 'eth_getBlockByNumber') return jsonResponse(1, { number: '0xa' });
      return errorResponse(1, -32601, 'unexpected');
    });
    expect(await reader({ finalityConfirmations: 12 }).getFinalizedBlock()).toBe(10n);
  });

  it('fails when the RPC does not return a finalized block', async () => {
    installFetch((request) => {
      if (request.method === 'eth_blockNumber') return jsonResponse(1, '0x64');
      if (request.method === 'eth_getBlockByNumber') return jsonResponse(1, null);
      return errorResponse(1, -32601, 'unexpected');
    });
    await expect(reader().getFinalizedBlock()).rejects.toThrow('finalized block');
  });

  it('maps receipts, returns null when missing and propagates RPC failures', async () => {
    const txHash = `0x${'aa'.repeat(32)}` as Hex;
    const receipt = {
      transactionHash: txHash,
      transactionIndex: '0x0',
      blockHash: `0x${'11'.repeat(32)}`,
      blockNumber: '0x5a',
      from: BASE_CREDIT,
      to: ETH_DISTRIBUTOR,
      cumulativeGasUsed: '0x5208',
      gasUsed: '0x5208',
      contractAddress: null,
      logs: [
        {
          address: ETH_DISTRIBUTOR,
          topics: [`0x${'ab'.repeat(32)}`],
          data: `0x${'cd'.repeat(4)}`,
          blockNumber: '0x5a',
          transactionHash: txHash,
          logIndex: '0x0',
          transactionIndex: '0x0',
          blockHash: `0x${'11'.repeat(32)}`,
          removed: false,
        },
      ],
      logsBloom: `0x${'00'.repeat(256)}`,
      status: '0x1',
      type: '0x2',
      effectiveGasPrice: '0x1',
    };
    let mode: 'ok' | 'missing' | 'reverted' | 'error' | 'http' = 'ok';
    installFetch((request) => {
      if (request.method !== 'eth_getTransactionReceipt') {
        return errorResponse(1, -32601, 'unexpected');
      }
      if (mode === 'missing') return jsonResponse(1, null);
      if (mode === 'error') return errorResponse(1, -32000, 'rpc down');
      if (mode === 'http') return new Response('bad gateway', { status: 500 });
      if (mode === 'reverted') return jsonResponse(1, { ...receipt, status: '0x0' });
      return jsonResponse(1, receipt);
    });
    const chain = reader();
    const mapped = await chain.getReceipt(txHash);
    expect(mapped).toEqual({
      transactionHash: txHash,
      blockNumber: 90n,
      blockHash: `0x${'11'.repeat(32)}`,
      status: 'success',
      logs: [
        {
          address: ETH_DISTRIBUTOR,
          topics: [`0x${'ab'.repeat(32)}` as Hex],
          data: `0x${'cd'.repeat(4)}` as Hex,
          blockNumber: 90n,
          blockHash: `0x${'11'.repeat(32)}` as Hex,
          transactionHash: txHash,
          logIndex: 0,
        },
      ],
    });
    mode = 'reverted';
    expect((await chain.getReceipt(txHash))?.status).toBe('reverted');
    mode = 'missing';
    expect(await chain.getReceipt(txHash)).toBeNull();
    mode = 'error';
    await expect(chain.getReceipt(txHash)).rejects.toThrow();
    mode = 'http';
    await expect(chain.getReceipt(txHash)).rejects.toThrow();
  });

  it('reads logs and normalizes fields', async () => {
    installFetch((request) => {
      if (request.method !== 'eth_getLogs') return errorResponse(1, -32601, 'unexpected');
      return jsonResponse(1, [
        {
          address: ETH_DISTRIBUTOR,
          topics: [`0x${'AB'.repeat(32)}`],
          data: `0x${'CD'.repeat(2)}`,
          blockNumber: '0x5b',
          blockHash: `0x${'22'.repeat(32)}`,
          transactionHash: `0x${'EF'.repeat(32)}`,
          logIndex: '0x2',
        },
      ]);
    });
    const chain = reader();
    const logs = await chain.getLogs({
      fromBlock: 1n,
      toBlock: 2n,
      address: ETH_DISTRIBUTOR,
      topics: [`0x${'ab'.repeat(32)}`],
    });
    expect(logs).toEqual([
      {
        address: ETH_DISTRIBUTOR,
        topics: [`0x${'ab'.repeat(32)}` as Hex],
        data: `0x${'cd'.repeat(2)}` as Hex,
        blockNumber: 91n,
        blockHash: `0x${'22'.repeat(32)}` as Hex,
        transactionHash: `0x${'ef'.repeat(32)}` as Hex,
        logIndex: 2,
      },
    ]);
    const ethLogsRequest = requests[0]!;
    expect(ethLogsRequest.method).toBe('eth_getLogs');
    expect(ethLogsRequest.params[0]).toMatchObject({
      address: ETH_DISTRIBUTOR,
      fromBlock: '0x1',
      toBlock: '0x2',
    });
  });

  it('retries once on transport failures and honors timeout', async () => {
    let attempts = 0;
    installFetch((request) => {
      if (request.method !== 'eth_blockNumber') return errorResponse(1, -32601, 'unexpected');
      attempts += 1;
      if (attempts === 1) return new Response('transient', { status: 500 });
      return jsonResponse(1, '0x10');
    });
    const retrying = reader({ rpcRetryCount: 1 });
    expect(await retrying.isReachable()).toBe(true);
    expect(attempts).toBe(2);

    installFetch((request) => {
      if (request.method !== 'eth_blockNumber') return errorResponse(1, -32601, 'unexpected');
      return new Promise<Response>((_resolve, reject) => {
        request.signal?.addEventListener('abort', () => {
          reject(new DOMException('aborted', 'AbortError'));
        });
      });
    });
    const timed = reader({ rpcTimeoutMs: 10, rpcRetryCount: 0 });
    await expect(timed.isReachable()).rejects.toThrow();
    expect(requests).toHaveLength(1);
  });
});

describe('error classifiers', () => {
  it('recognizes pruned history and block range limit errors', () => {
    expect(isPrunedHistoryError(Object.assign(new Error('x'), { code: 4444 }))).toBe(true);
    expect(isPrunedHistoryError(new Error('pruned history unavailable'))).toBe(true);
    expect(
      isPrunedHistoryError(
        Object.assign(new Error('outer'), { cause: new Error('pruned history') }),
      ),
    ).toBe(true);
    expect(isPrunedHistoryError('pruned history')).toBe(true);
    expect(isPrunedHistoryError(new Error('other'))).toBe(false);

    expect(isBlockRangeLimitError(new Error('block range too large'))).toBe(true);
    expect(isBlockRangeLimitError(new Error('block range limit exceeded: 5 blocks'))).toBe(true);
    expect(isBlockRangeLimitError(new Error('rate limit exceeded'))).toBe(false);
    expect(isBlockRangeLimitError(new Error('limit exceeded'))).toBe(false);
    expect(isBlockRangeLimitError(new Error('query returned more than 10000 results'))).toBe(true);
    expect(isBlockRangeLimitError(new Error('response size too big'))).toBe(true);
    expect(
      isBlockRangeLimitError(
        Object.assign(new Error('outer'), { cause: new Error('too many results') }),
      ),
    ).toBe(true);
    expect(isBlockRangeLimitError(new Error('other'))).toBe(false);
  });
});
