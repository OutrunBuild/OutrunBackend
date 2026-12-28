import type { Hex } from 'viem';

import type {
  ChainLog,
  ChainReader,
  MerkleCampaignView,
  TxReceipt,
  VoucherPoolView,
} from '../../src/claim/chain.ts';
import type { EvmAddress } from '../../src/claim/chains.ts';

export interface LogsInput {
  fromBlock: bigint;
  toBlock: bigint;
  address: EvmAddress;
  topics: readonly (Hex | null)[];
}

export class FakeChainReader implements ChainReader {
  readonly chainId: number;
  readonly distributor: EvmAddress;
  readonly credit: EvmAddress;
  campaign: MerkleCampaignView | null;
  voucherPool: VoucherPoolView | null;
  mintCap: bigint;
  symbol = 'crUUSD';
  decimals = 18;
  distributorPaused = false;
  reachable = true;
  failReads = false;
  blockNumber = 100n;
  finalizedBlock = 100n;
  readonly claimed = new Map<string, bigint>();
  readonly usedVouchers = new Set<string>();
  readonly receipts = new Map<string, TxReceipt>();
  readonly blockHashes = new Map<bigint, Hex>();
  logs: ChainLog[] = [];
  code = new Map<string, boolean>();
  readonly callCounts = new Map<string, number>();
  readonly callArgs: Array<{ method: string; args: unknown[] }> = [];
  readonly errors = new Map<string, unknown>();
  readonly delays = new Map<string, number>();
  readonly hanging = new Set<string>();
  readonly gates = new Map<string, Promise<void>>();
  maxLogRange: bigint | null = null;
  getLogsError: ((input: LogsInput) => unknown) | null = null;
  private readonly campaigns = new Map<string, MerkleCampaignView | null>();
  private readonly voucherPools = new Map<string, VoucherPoolView | null>();
  private readonly mintCaps = new Map<string, bigint>();

  constructor(input: {
    chainId: number;
    distributor: EvmAddress;
    credit: EvmAddress;
    campaign: MerkleCampaignView | null;
    voucherPool?: VoucherPoolView | null;
    mintCap: bigint;
  }) {
    this.chainId = input.chainId;
    this.distributor = input.distributor;
    this.credit = input.credit;
    this.campaign = input.campaign;
    this.voucherPool = input.voucherPool ?? null;
    this.mintCap = input.mintCap;
    this.code.set(this.distributor.toLowerCase(), true);
    this.code.set(this.credit.toLowerCase(), true);
  }

  count(method: string): number {
    return this.callCounts.get(method) ?? 0;
  }

  resetCounts(): void {
    this.callCounts.clear();
    this.callArgs.length = 0;
  }

  setError(method: string, error: unknown): void {
    if (error === null || error === undefined) this.errors.delete(method);
    else this.errors.set(method, error);
  }

  setDelay(method: string, ms: number): void {
    if (ms <= 0) this.delays.delete(method);
    else this.delays.set(method, ms);
  }

  setHang(method: string, hang = true): void {
    if (hang) this.hanging.add(method);
    else this.hanging.delete(method);
  }

  setGate(method: string, gate: Promise<void> | null): void {
    if (gate === null) this.gates.delete(method);
    else this.gates.set(method, gate);
  }

  setCampaign(campaignId: bigint, campaign: MerkleCampaignView | null): void {
    this.campaigns.set(campaignId.toString(), campaign);
  }

  setVoucherPool(poolId: bigint, voucherPool: VoucherPoolView | null): void {
    this.voucherPools.set(poolId.toString(), voucherPool);
  }

  setMintCap(credit: EvmAddress, minter: EvmAddress, cap: bigint): void {
    this.mintCaps.set(`${credit.toLowerCase()}:${minter.toLowerCase()}`, cap);
  }

  private async enter(method: string, args: unknown[]): Promise<void> {
    this.callCounts.set(method, this.count(method) + 1);
    this.callArgs.push({ method, args });
    const delay = this.delays.get(method);
    if (delay !== undefined) await new Promise((resolve) => setTimeout(resolve, delay));
    const gate = this.gates.get(method);
    if (gate !== undefined) await gate;
    if (this.hanging.has(method)) await new Promise<never>(() => {});
    if (!this.reachable) throw new Error('fake RPC unreachable');
    if (this.failReads) throw new Error('fake RPC read failure');
    if (this.errors.has(method)) throw this.errors.get(method);
  }

  async isReachable(): Promise<boolean> {
    await this.enter('isReachable', []);
    return true;
  }

  async hasCode(address: EvmAddress): Promise<boolean> {
    await this.enter('hasCode', [address]);
    return this.code.get(address.toLowerCase()) ?? false;
  }

  async readSymbol(credit: EvmAddress): Promise<string> {
    await this.enter('readSymbol', [credit]);
    return this.symbol;
  }

  async readDecimals(credit: EvmAddress): Promise<number> {
    await this.enter('readDecimals', [credit]);
    return this.decimals;
  }

  async readMintCap(credit: EvmAddress, minter: EvmAddress): Promise<bigint> {
    await this.enter('readMintCap', [credit, minter]);
    return this.mintCaps.get(`${credit.toLowerCase()}:${minter.toLowerCase()}`) ?? this.mintCap;
  }

  async readDistributorPaused(): Promise<boolean> {
    await this.enter('readDistributorPaused', []);
    return this.distributorPaused;
  }

  async readCampaign(campaignId: bigint): Promise<MerkleCampaignView | null> {
    await this.enter('readCampaign', [campaignId]);
    if (this.campaigns.has(campaignId.toString())) {
      return this.campaigns.get(campaignId.toString()) ?? null;
    }
    return this.campaign;
  }

  async readVoucherPool(poolId: bigint): Promise<VoucherPoolView | null> {
    await this.enter('readVoucherPool', [poolId]);
    if (this.voucherPools.has(poolId.toString())) {
      return this.voucherPools.get(poolId.toString()) ?? null;
    }
    return this.voucherPool;
  }

  async readClaimed(campaignId: bigint, account: EvmAddress): Promise<bigint> {
    await this.enter('readClaimed', [campaignId, account]);
    return this.claimed.get(`${campaignId.toString()}:${account.toLowerCase()}`) ?? 0n;
  }

  async readUsedVoucher(poolId: bigint, voucherId: Hex): Promise<boolean> {
    await this.enter('readUsedVoucher', [poolId, voucherId]);
    return this.usedVouchers.has(`${poolId.toString()}:${voucherId.toLowerCase()}`);
  }

  async getFinalizedBlock(): Promise<bigint> {
    await this.enter('getFinalizedBlock', []);
    return this.finalizedBlock;
  }

  async getBlockHash(blockNumber: bigint): Promise<Hex | null> {
    await this.enter('getBlockHash', [blockNumber]);
    if (this.blockHashes.has(blockNumber)) {
      return this.blockHashes.get(blockNumber) ?? null;
    }
    return this.defaultBlockHash(blockNumber);
  }

  private defaultBlockHash(blockNumber: bigint): Hex {
    const chainHex = this.chainId.toString(16).padStart(8, '0');
    const blockHex = blockNumber.toString(16).padStart(56, '0');
    return `0x${chainHex}${blockHex}` as Hex;
  }

  setBlockHash(blockNumber: bigint, hash: Hex): void {
    this.blockHashes.set(blockNumber, hash.toLowerCase() as Hex);
  }

  async getReceipt(txHash: Hex): Promise<TxReceipt | null> {
    await this.enter('getReceipt', [txHash]);
    const receipt = this.receipts.get(txHash.toLowerCase());
    if (receipt === undefined) return null;
    const blockHash = receipt.blockHash ?? this.defaultBlockHash(receipt.blockNumber);
    return {
      ...receipt,
      blockHash,
      logs: receipt.logs.map((log) => ({
        ...log,
        blockHash: log.blockHash ?? blockHash,
      })),
    };
  }

  async getLogs(input: LogsInput): Promise<ChainLog[]> {
    await this.enter('getLogs', [input]);
    if (this.getLogsError !== null) {
      const error = this.getLogsError(input);
      if (error !== undefined && error !== null) throw error;
    }
    if (this.maxLogRange !== null && input.toBlock - input.fromBlock + 1n > this.maxLogRange) {
      const error = new Error(
        `block range limit exceeded: ${(input.toBlock - input.fromBlock + 1n).toString()} blocks`,
      ) as Error & { code?: number };
      error.code = -32005;
      throw error;
    }
    const filterTopic = input.topics[0] as unknown;
    const wanted = Array.isArray(filterTopic)
      ? (filterTopic as unknown[]).map((value) => String(value).toLowerCase())
      : filterTopic === null || filterTopic === undefined
        ? null
        : [String(filterTopic).toLowerCase()];
    return this.logs
      .filter(
        (log) =>
          log.address.toLowerCase() === input.address.toLowerCase() &&
          log.blockNumber >= input.fromBlock &&
          log.blockNumber <= input.toBlock &&
          (wanted === null ||
            (log.topics[0] !== undefined && wanted.includes(log.topics[0].toLowerCase()))),
      )
      .map((log) => ({
        ...log,
        blockHash: log.blockHash ?? this.defaultBlockHash(log.blockNumber),
      }));
  }

  setClaimed(campaignId: bigint, account: EvmAddress, amountWei: bigint): void {
    this.claimed.set(`${campaignId.toString()}:${account.toLowerCase()}`, amountWei);
  }

  setUsedVoucher(poolId: bigint, voucherId: Hex, used = true): void {
    const key = `${poolId.toString()}:${voucherId.toLowerCase()}`;
    if (used) this.usedVouchers.add(key);
    else this.usedVouchers.delete(key);
  }

  setReceipt(receipt: TxReceipt): void {
    this.receipts.set(receipt.transactionHash.toLowerCase(), receipt);
  }

  addLog(log: ChainLog): void {
    this.logs.push(log);
  }
}
