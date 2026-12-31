import {
  createPublicClient,
  decodeFunctionResult,
  encodeFunctionData,
  http,
  parseAbi,
  TransactionReceiptNotFoundError,
  type Hex,
} from 'viem';

import type { EvmAddress } from './chains.ts';

export interface MerkleCampaignView {
  credit: EvmAddress;
  startTime: number;
  endTime: number;
  cap: bigint;
  minted: bigint;
  signer: EvmAddress;
  merkleRoot: Hex;
  requireSigner: boolean;
  paused: boolean;
}

export interface VoucherPoolView {
  credit: EvmAddress;
  startTime: number;
  endTime: number;
  cap: bigint;
  minted: bigint;
  signer: EvmAddress;
  maxClaimAmount: bigint;
  paused: boolean;
}

export interface ChainValidationState {
  symbol: string | null;
  decimals: number | null;
  campaign: MerkleCampaignView | null;
  voucherPool: VoucherPoolView | null;
  mintCap: bigint | null;
  failed: {
    symbol: boolean;
    decimals: boolean;
    campaign: boolean;
    voucherPool: boolean;
    mintCap: boolean;
  };
}

export interface ChainConfigState {
  paused: boolean | null;
  campaign: MerkleCampaignView | null;
  voucherPool: VoucherPoolView | null;
}

export interface CampaignWithPaused {
  campaign: MerkleCampaignView | null;
  paused: boolean;
}

export interface VoucherPoolWithPaused {
  voucherPool: VoucherPoolView | null;
  paused: boolean;
}

export interface ChainLog {
  address: EvmAddress;
  topics: readonly Hex[];
  data: Hex;
  blockNumber: bigint;
  blockHash?: Hex | undefined;
  transactionHash: Hex;
  logIndex: number;
}

export interface TxReceipt {
  transactionHash: Hex;
  blockNumber: bigint;
  blockHash?: Hex | undefined;
  status: 'success' | 'reverted';
  logs: readonly ChainLog[];
}

export interface ChainReader {
  readonly chainId: number;
  isReachable(): Promise<boolean>;
  hasCode(address: EvmAddress): Promise<boolean>;
  readSymbol(credit: EvmAddress): Promise<string>;
  readDecimals(credit: EvmAddress): Promise<number>;
  readMintCap(credit: EvmAddress, minter: EvmAddress): Promise<bigint>;
  readDistributorPaused(): Promise<boolean>;
  readCampaign(campaignId: bigint): Promise<MerkleCampaignView | null>;
  readVoucherPool(poolId: bigint): Promise<VoucherPoolView | null>;
  readCampaignWithPaused?(campaignId: bigint): Promise<CampaignWithPaused>;
  readVoucherPoolWithPaused?(poolId: bigint): Promise<VoucherPoolWithPaused>;
  readConfigState?(input: {
    campaignId: bigint;
    voucherPoolId?: bigint | undefined;
  }): Promise<ChainConfigState>;
  readValidationBundle?(input: {
    campaignId: bigint;
    voucherPoolId?: bigint | undefined;
    credit: EvmAddress;
    minter: EvmAddress;
  }): Promise<ChainValidationState>;
  readClaimed(campaignId: bigint, account: EvmAddress): Promise<bigint>;
  readUsedVoucher(poolId: bigint, voucherId: Hex): Promise<boolean>;
  getFinalizedBlock(): Promise<bigint>;
  getBlockHash?(blockNumber: bigint): Promise<Hex | null>;
  getReceipt(txHash: Hex): Promise<TxReceipt | null>;
  getLogs(input: {
    fromBlock: bigint;
    toBlock: bigint;
    address: EvmAddress;
    topics: readonly (Hex | null)[];
  }): Promise<ChainLog[]>;
}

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

export const MULTICALL3_ADDRESS = '0xca11bde05977b3631167028862be2a173976ca11' as EvmAddress;

function toAddress(value: unknown): EvmAddress {
  return String(value).toLowerCase() as EvmAddress;
}

type CampaignTuple = readonly [
  string,
  bigint,
  boolean,
  boolean,
  string,
  bigint,
  Hex,
  bigint,
  bigint,
];

type VoucherPoolTuple = readonly [string, bigint, boolean, string, bigint, bigint, bigint, bigint];

function campaignFromTuple(result: CampaignTuple): MerkleCampaignView | null {
  const credit = toAddress(result[0]);
  if (credit === '0x0000000000000000000000000000000000000000') return null;
  return {
    credit,
    startTime: Number(result[1]),
    requireSigner: Boolean(result[2]),
    paused: Boolean(result[3]),
    signer: toAddress(result[4]),
    endTime: Number(result[5]),
    merkleRoot: result[6],
    cap: BigInt(result[7]),
    minted: BigInt(result[8]),
  };
}

function voucherPoolFromTuple(result: VoucherPoolTuple): VoucherPoolView | null {
  const credit = toAddress(result[0]);
  if (credit === '0x0000000000000000000000000000000000000000') return null;
  return {
    credit,
    startTime: Number(result[1]),
    paused: Boolean(result[2]),
    signer: toAddress(result[3]),
    endTime: Number(result[4]),
    cap: BigInt(result[5]),
    minted: BigInt(result[6]),
    maxClaimAmount: BigInt(result[7]),
  };
}

interface ViemChainReaderOptions {
  chainId: number;
  rpcUrl: string;
  distributor: EvmAddress;
  credit: EvmAddress;
  finalityConfirmations: number;
  rpcTimeoutMs?: number | undefined;
  rpcRetryCount?: number | undefined;
}

function errorSignals(error: unknown): { codes: string[]; text: string } {
  const codes: string[] = [];
  const messages: string[] = [];
  let current: unknown = error;
  const seen = new Set<unknown>();
  while (current !== null && typeof current === 'object' && !seen.has(current)) {
    seen.add(current);
    const record = current as {
      code?: unknown;
      message?: unknown;
      cause?: unknown;
      shortMessage?: unknown;
    };
    if (record.code !== undefined && record.code !== null) codes.push(String(record.code));
    if (typeof record.message === 'string') messages.push(record.message);
    if (typeof record.shortMessage === 'string') messages.push(record.shortMessage);
    current = record.cause;
  }
  if (messages.length === 0) messages.push(String(error));
  return { codes, text: messages.join(' ') };
}

export function isPrunedHistoryError(error: unknown): boolean {
  const { codes, text } = errorSignals(error);
  return codes.includes('4444') || /pruned history/i.test(text);
}

export function isBlockRangeLimitError(error: unknown): boolean {
  const { text } = errorSignals(error);
  return (
    /(?:block|log|query)[^a-z0-9]*range/i.test(text) ||
    /max(?:imum)?\s+(?:block|range|results)/i.test(text) ||
    /too many (?:results|logs)/i.test(text) ||
    /range.*too\s+(?:large|wide)/i.test(text) ||
    /exceed.*block\s+range/i.test(text) ||
    /query returned more than/i.test(text) ||
    /response size/i.test(text)
  );
}

export function createViemChainReader(options: ViemChainReaderOptions): ChainReader {
  const client = createPublicClient({
    transport: http(options.rpcUrl, {
      timeout: options.rpcTimeoutMs ?? 4000,
      retryCount: options.rpcRetryCount ?? 1,
      retryDelay: 300,
    }),
  });

  const readContract = async (
    to: EvmAddress,
    abi: typeof DISTRIBUTOR_ABI | typeof CREDIT_ABI,
    functionName: string,
    args: readonly unknown[] = [],
  ) => {
    const data = await client.call({
      to,
      data: encodeFunctionData({
        abi,
        functionName,
        args,
      } as never),
    });
    return decodeFunctionResult({
      abi,
      functionName,
      data: data.data ?? '0x',
    } as never) as unknown;
  };

  const readDistributor = (functionName: string, args: readonly unknown[] = []) =>
    readContract(options.distributor, DISTRIBUTOR_ABI, functionName, args);

  const readCredit = (credit: EvmAddress, functionName: string, args: readonly unknown[] = []) =>
    readContract(credit, CREDIT_ABI, functionName, args);

  const multicall3Raw = async (
    requests: readonly { target: EvmAddress; callData: Hex }[],
  ): Promise<readonly { success: boolean; returnData: Hex }[]> => {
    const data = await client.call({
      to: MULTICALL3_ADDRESS,
      data: encodeFunctionData({
        abi: MULTICALL3_ABI,
        functionName: 'aggregate3',
        args: [
          requests.map((request) => ({
            target: request.target,
            allowFailure: true,
            callData: request.callData,
          })),
        ],
      } as never),
    });
    const results = decodeFunctionResult({
      abi: MULTICALL3_ABI,
      functionName: 'aggregate3',
      data: data.data ?? '0x',
    } as never) as readonly { success: boolean; returnData: Hex }[];
    return results;
  };

  const multicall3 = async (
    requests: readonly { target: EvmAddress; callData: Hex }[],
  ): Promise<Hex[]> => {
    const results = await multicall3Raw(requests);
    return results.map((result) => {
      if (!result.success) throw new Error('multicall3 call failed');
      return result.returnData;
    });
  };

  const encodeCall = (
    target: EvmAddress,
    abi: typeof DISTRIBUTOR_ABI | typeof CREDIT_ABI,
    functionName: string,
    args: readonly unknown[] = [],
  ): { target: EvmAddress; callData: Hex } => ({
    target,
    callData: encodeFunctionData({ abi, functionName, args } as never),
  });

  const decodeCredit = (functionName: string, returnData: Hex): unknown =>
    decodeFunctionResult({
      abi: CREDIT_ABI,
      functionName,
      data: returnData,
    } as never);

  const decodeDistributor = (functionName: string, returnData: Hex): unknown =>
    decodeFunctionResult({
      abi: DISTRIBUTOR_ABI,
      functionName,
      data: returnData,
    } as never);

  return {
    chainId: options.chainId,
    async isReachable() {
      await client.getBlockNumber();
      return true;
    },
    async hasCode(address) {
      const code = await client.getCode({ address });
      return code !== undefined && code !== '0x' && code.length > 2;
    },
    async readSymbol(credit) {
      return String((await readCredit(credit, 'symbol')) as string);
    },
    async readDecimals(credit) {
      return Number((await readCredit(credit, 'decimals')) as bigint);
    },
    async readMintCap(credit, minter) {
      return BigInt((await readCredit(credit, 'mintCap', [minter])) as bigint);
    },
    async readDistributorPaused() {
      return Boolean(await readDistributor('paused'));
    },
    async readCampaign(campaignId) {
      return campaignFromTuple(
        (await readDistributor('getMerkleCampaign', [campaignId])) as CampaignTuple,
      );
    },
    async readCampaignWithPaused(campaignId) {
      const returnData = await multicall3([
        encodeCall(options.distributor, DISTRIBUTOR_ABI, 'paused'),
        encodeCall(options.distributor, DISTRIBUTOR_ABI, 'getMerkleCampaign', [campaignId]),
      ]);
      return {
        paused: Boolean(decodeDistributor('paused', returnData[0]!)),
        campaign: campaignFromTuple(
          decodeDistributor('getMerkleCampaign', returnData[1]!) as CampaignTuple,
        ),
      };
    },
    async readVoucherPool(poolId) {
      return voucherPoolFromTuple(
        (await readDistributor('getVoucherPool', [poolId])) as VoucherPoolTuple,
      );
    },
    async readVoucherPoolWithPaused(poolId) {
      const returnData = await multicall3([
        encodeCall(options.distributor, DISTRIBUTOR_ABI, 'paused'),
        encodeCall(options.distributor, DISTRIBUTOR_ABI, 'getVoucherPool', [poolId]),
      ]);
      return {
        paused: Boolean(decodeDistributor('paused', returnData[0]!)),
        voucherPool: voucherPoolFromTuple(
          decodeDistributor('getVoucherPool', returnData[1]!) as VoucherPoolTuple,
        ),
      };
    },
    async readConfigState(input) {
      const requests = [
        encodeCall(options.distributor, DISTRIBUTOR_ABI, 'paused'),
        encodeCall(options.distributor, DISTRIBUTOR_ABI, 'getMerkleCampaign', [input.campaignId]),
      ];
      if (input.voucherPoolId !== undefined) {
        requests.push(
          encodeCall(options.distributor, DISTRIBUTOR_ABI, 'getVoucherPool', [input.voucherPoolId]),
        );
      }
      const results = await multicall3Raw(requests);
      const decode = (index: number, fn: string): unknown => {
        const result = results[index];
        if (result === undefined || !result.success) return null;
        try {
          return decodeDistributor(fn, result.returnData);
        } catch {
          return null;
        }
      };
      return {
        paused: (() => {
          const value = decode(0, 'paused');
          return value === null ? null : Boolean(value);
        })(),
        campaign: (() => {
          const value = results[1]?.success === true ? decode(1, 'getMerkleCampaign') : null;
          return value === null ? null : campaignFromTuple(value as CampaignTuple);
        })(),
        voucherPool:
          input.voucherPoolId === undefined
            ? null
            : (() => {
                const value = results[2]?.success === true ? decode(2, 'getVoucherPool') : null;
                return value === null ? null : voucherPoolFromTuple(value as VoucherPoolTuple);
              })(),
      };
    },
    async readValidationBundle(input) {
      const requests = [
        encodeCall(input.credit, CREDIT_ABI, 'symbol'),
        encodeCall(input.credit, CREDIT_ABI, 'decimals'),
        encodeCall(options.distributor, DISTRIBUTOR_ABI, 'getMerkleCampaign', [input.campaignId]),
      ];
      if (input.voucherPoolId !== undefined) {
        requests.push(
          encodeCall(options.distributor, DISTRIBUTOR_ABI, 'getVoucherPool', [input.voucherPoolId]),
        );
      }
      requests.push(encodeCall(input.credit, CREDIT_ABI, 'mintCap', [input.minter]));
      const results = await multicall3Raw(requests);
      let index = 0;
      const take = () => results[index++];
      const decode = (
        result: { success: boolean; returnData: Hex } | undefined,
        fn: string,
        distributor = false,
      ): { ok: boolean; value: unknown } => {
        if (result === undefined || !result.success) return { ok: false, value: null };
        try {
          return {
            ok: true,
            value: distributor
              ? decodeDistributor(fn, result.returnData)
              : decodeCredit(fn, result.returnData),
          };
        } catch {
          return { ok: false, value: null };
        }
      };
      const symbolRaw = take();
      const decimalsRaw = take();
      const campaignRaw = take();
      const voucherPoolRaw = input.voucherPoolId === undefined ? undefined : take();
      const mintCapRaw = take();
      const symbolResult = decode(symbolRaw, 'symbol');
      const decimalsResult = decode(decimalsRaw, 'decimals');
      const campaignResult = decode(campaignRaw, 'getMerkleCampaign', true);
      const voucherPoolResult =
        voucherPoolRaw === undefined ? undefined : decode(voucherPoolRaw, 'getVoucherPool', true);
      const mintCapResult = decode(mintCapRaw, 'mintCap');
      return {
        symbol: symbolResult.ok ? String(symbolResult.value) : null,
        decimals: decimalsResult.ok ? Number(decimalsResult.value) : null,
        campaign: campaignResult.ok
          ? campaignFromTuple(campaignResult.value as CampaignTuple)
          : null,
        voucherPool:
          voucherPoolResult === undefined || !voucherPoolResult.ok
            ? null
            : voucherPoolFromTuple(voucherPoolResult.value as VoucherPoolTuple),
        mintCap: mintCapResult.ok ? BigInt(mintCapResult.value as bigint) : null,
        failed: {
          symbol: !symbolResult.ok,
          decimals: !decimalsResult.ok,
          campaign: !campaignResult.ok,
          voucherPool: voucherPoolResult === undefined ? false : !voucherPoolResult.ok,
          mintCap: !mintCapResult.ok,
        },
      };
    },
    async readClaimed(campaignId, account) {
      return BigInt((await readDistributor('claimed', [campaignId, account])) as bigint);
    },
    async readUsedVoucher(poolId, voucherId) {
      return Boolean(await readDistributor('usedVoucher', [poolId, voucherId]));
    },
    async getFinalizedBlock() {
      const [latest, finalizedBlock] = await Promise.all([
        client.getBlockNumber(),
        client.request({
          method: 'eth_getBlockByNumber',
          params: ['finalized', false],
        }),
      ]);
      const finalizedNumber = (finalizedBlock as { number?: string } | null)?.number;
      if (finalizedNumber === undefined) {
        throw new Error('RPC did not return a finalized block');
      }
      const confirmations = BigInt(options.finalityConfirmations);
      const confirmationFloor = latest > confirmations ? latest - confirmations : 0n;
      const chainFinalized = BigInt(finalizedNumber);
      return chainFinalized < confirmationFloor ? chainFinalized : confirmationFloor;
    },
    async getBlockHash(blockNumber) {
      const block = (await client.request({
        method: 'eth_getBlockByNumber',
        params: [`0x${blockNumber.toString(16)}`, false],
      })) as { hash?: string | null } | null;
      const hash = block?.hash;
      if (typeof hash !== 'string' || !/^0x[0-9a-fA-F]{64}$/.test(hash)) return null;
      return hash.toLowerCase() as Hex;
    },
    async getReceipt(txHash) {
      let receipt;
      try {
        receipt = await client.getTransactionReceipt({ hash: txHash });
      } catch (error) {
        if (error instanceof TransactionReceiptNotFoundError) return null;
        throw error;
      }
      return {
        transactionHash: receipt.transactionHash,
        blockNumber: receipt.blockNumber,
        blockHash: receipt.blockHash.toLowerCase() as Hex,
        status: receipt.status,
        logs: receipt.logs.map((log) => ({
          address: toAddress(log.address),
          topics: log.topics as readonly Hex[],
          data: log.data,
          blockNumber: log.blockNumber,
          blockHash: log.blockHash.toLowerCase() as Hex,
          transactionHash: log.transactionHash,
          logIndex: log.logIndex,
        })),
      };
    },
    async getLogs(input) {
      const quantity = (value: bigint): Hex => `0x${value.toString(16)}` as Hex;
      const rawLogs = (await client.request({
        method: 'eth_getLogs',
        params: [
          {
            address: input.address,
            fromBlock: quantity(input.fromBlock),
            toBlock: quantity(input.toBlock),
            topics: input.topics as never,
          },
        ],
      })) as unknown as Array<{
        address: string;
        topics: string[];
        data: string;
        blockNumber: string;
        blockHash: string;
        transactionHash: string;
        logIndex: string;
      }>;
      if (!Array.isArray(rawLogs)) {
        throw new Error(`eth_getLogs on chain ${options.chainId} returned a non-array result`);
      }
      const logs = rawLogs;
      return logs.map((log) => ({
        address: toAddress(log.address),
        topics: log.topics.map((topic) => topic.toLowerCase() as Hex),
        data: log.data.toLowerCase() as Hex,
        blockNumber: BigInt(log.blockNumber),
        blockHash:
          typeof log.blockHash === 'string' && /^0x[0-9a-fA-F]{64}$/.test(log.blockHash)
            ? (log.blockHash.toLowerCase() as Hex)
            : undefined,
        transactionHash: log.transactionHash.toLowerCase() as Hex,
        logIndex: Number(BigInt(log.logIndex)),
      }));
    },
  };
}
