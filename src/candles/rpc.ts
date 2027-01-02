import { errorMessageOf } from '../redact.ts';

import type { BlockHeader, RawRpcLog } from './types.ts';

export type LogTopic = string | readonly string[] | null;

export type LogFilter = {
  address?: string;
  topics?: readonly LogTopic[];
  fromBlock?: bigint;
  toBlock?: bigint;
};

export type RpcBudgetSnapshot = {
  requests: number;
  getLogsCalls: number;
  byMethod: Readonly<Record<string, number>>;
};

export type CandleRpc = {
  chainId: number;
  getBlockNumber(): Promise<bigint>;
  getBlockHeader(block: bigint | 'latest' | 'finalized'): Promise<BlockHeader | null>;
  getLogs(filter: LogFilter, signal?: AbortSignal): Promise<RawRpcLog[]>;
  call(to: string, data: string, signal?: AbortSignal): Promise<string>;
  budget(): RpcBudgetSnapshot;
};

export type RpcBudgetCounter = {
  count(method: string): void;
  snapshot(): RpcBudgetSnapshot;
};

export function createRpcBudgetCounter(): RpcBudgetCounter {
  let requests = 0;
  let getLogsCalls = 0;
  const byMethod: Record<string, number> = {};
  return {
    count(method: string) {
      requests += 1;
      byMethod[method] = (byMethod[method] ?? 0) + 1;
      if (method === 'eth_getLogs') getLogsCalls += 1;
    },
    snapshot() {
      return { requests, getLogsCalls, byMethod: { ...byMethod } };
    },
  };
}

type JsonRpcResponse = {
  jsonrpc?: string;
  id?: number | string | null;
  result?: unknown;
  error?: { code?: number; message?: string };
};

type RawLogPayload = {
  address: string;
  topics?: string[];
  data: string;
  blockNumber?: string | null;
  blockHash?: string | null;
  logIndex?: string | null;
  transactionHash?: string | null;
  removed?: boolean;
};

function hexToBigInt(value: string): bigint {
  if (!/^0x[0-9a-fA-F]+$/.test(value)) throw new Error('invalid hex quantity');
  return BigInt(value);
}

function numberHex(value: bigint): string {
  return `0x${value.toString(16)}`;
}

function parseBlockHeader(result: unknown): BlockHeader | null {
  if (result === null || result === undefined) return null;
  if (typeof result !== 'object') throw new Error('block header payload is not an object');
  const record = result as Record<string, unknown>;
  const number = record.number;
  const hash = record.hash;
  const parentHash = record.parentHash;
  const timestamp = record.timestamp;
  if (
    typeof number !== 'string' ||
    typeof hash !== 'string' ||
    typeof parentHash !== 'string' ||
    typeof timestamp !== 'string'
  ) {
    throw new Error('block header payload is missing required fields');
  }
  return {
    number: hexToBigInt(number),
    hash: hash.toLowerCase(),
    parentHash: parentHash.toLowerCase(),
    timestamp: hexToBigInt(timestamp),
  };
}

function parseRawLog(payload: RawLogPayload): RawRpcLog {
  const blockNumberRaw = payload.blockNumber;
  const logIndexRaw = payload.logIndex;
  if (typeof blockNumberRaw !== 'string' || typeof logIndexRaw !== 'string') {
    throw new Error('log payload is missing blockNumber/logIndex');
  }
  return {
    address: payload.address.toLowerCase(),
    topics: (payload.topics ?? []).map((topic) => topic.toLowerCase()),
    data: payload.data,
    blockNumber: hexToBigInt(blockNumberRaw),
    blockHash: payload.blockHash == null ? null : payload.blockHash.toLowerCase(),
    logIndex: Number(hexToBigInt(logIndexRaw)),
    transactionHash: payload.transactionHash == null ? null : payload.transactionHash.toLowerCase(),
    removed: payload.removed === true,
  };
}

function serializeFilter(filter: LogFilter): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  if (filter.address !== undefined) out.address = filter.address.toLowerCase();
  if (filter.topics !== undefined) {
    out.topics = filter.topics.map((topic) => {
      if (topic === null) return null;
      if (typeof topic === 'string') return topic.toLowerCase();
      return topic.map((item) => item.toLowerCase());
    });
  }
  if (filter.fromBlock !== undefined) out.fromBlock = numberHex(filter.fromBlock);
  if (filter.toBlock !== undefined) out.toBlock = numberHex(filter.toBlock);
  return out;
}

export type HttpCandleRpcOptions = {
  chainId: number;
  url: string;
  timeoutMs?: number;
  fetchImpl?: typeof fetch;
};

/** JSON-RPC HTTP transport for the candle worker. */
export function createHttpCandleRpc(options: HttpCandleRpcOptions): CandleRpc {
  const timeoutMs = options.timeoutMs ?? 15_000;
  const fetchImpl = options.fetchImpl ?? fetch;
  const budgetCounter = createRpcBudgetCounter();
  let nextId = 1;

  async function request<T>(method: string, params: unknown[], signal?: AbortSignal): Promise<T> {
    budgetCounter.count(method);
    const body = JSON.stringify({ jsonrpc: '2.0', id: nextId++, method, params });
    const timeoutSignal = AbortSignal.timeout(timeoutMs);
    const combined =
      signal === undefined ? timeoutSignal : AbortSignal.any([signal, timeoutSignal]);
    let response: Response;
    try {
      response = await fetchImpl(options.url, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body,
        signal: combined,
      });
    } catch (error) {
      throw new Error(`RPC ${method} transport failed: ${errorMessageOf(error)}`);
    }
    if (!response.ok) {
      throw new Error(`RPC ${method} answered HTTP ${response.status}`);
    }
    let parsed: JsonRpcResponse;
    try {
      parsed = (await response.json()) as JsonRpcResponse;
    } catch (error) {
      throw new Error(`RPC ${method} returned invalid JSON: ${errorMessageOf(error)}`);
    }
    if (parsed.error !== undefined) {
      const code = parsed.error.code === undefined ? '' : ` (${String(parsed.error.code)})`;
      throw new Error(`RPC ${method} failed${code}: ${parsed.error.message ?? 'unknown error'}`);
    }
    return parsed.result as T;
  }

  return {
    chainId: options.chainId,
    async getBlockNumber() {
      const result = await request<string>('eth_blockNumber', []);
      return hexToBigInt(result);
    },
    async getBlockHeader(block) {
      const param = typeof block === 'string' ? block : numberHex(block);
      const result = await request<unknown>('eth_getBlockByNumber', [param, false]);
      return parseBlockHeader(result);
    },
    async getLogs(filter, signal) {
      const result = await request<RawLogPayload[]>(
        'eth_getLogs',
        [serializeFilter(filter)],
        signal,
      );
      if (!Array.isArray(result)) throw new Error('eth_getLogs returned a non-array');
      return result.map(parseRawLog);
    },
    async call(to, data, signal) {
      const result = await request<string>('eth_call', [{ to, data }, 'latest'], signal);
      if (typeof result !== 'string') throw new Error('eth_call returned a non-string');
      return result;
    },
    budget: () => budgetCounter.snapshot(),
  };
}

/** Build the HTTP JSON-RPC client for a resolved chain config. */
export function createCandleRpc(
  chain: { chainId: number; rpcUrl: string },
  timeoutMs?: number,
): CandleRpc {
  return createHttpCandleRpc({
    chainId: chain.chainId,
    url: chain.rpcUrl,
    ...(timeoutMs === undefined ? {} : { timeoutMs }),
  });
}

function deferred<T>(): {
  promise: Promise<T>;
  resolve(value: T): void;
  reject(error: unknown): void;
} {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

export type BlockHeaderCache = {
  get(blockNumber: bigint): Promise<BlockHeader>;
  seed(header: BlockHeader): void;
  clear(): void;
};

export function createBlockHeaderCache(
  rpc: Pick<CandleRpc, 'getBlockHeader'>,
  maxEntries = 4096,
): BlockHeaderCache {
  const cache = new Map<bigint, BlockHeader>();
  return {
    async get(blockNumber) {
      const cached = cache.get(blockNumber);
      if (cached !== undefined) return cached;
      const header = await rpc.getBlockHeader(blockNumber);
      if (header === null) throw new Error(`block header ${blockNumber.toString()} is missing`);
      if (header.number !== blockNumber) {
        throw new Error(
          `block header mismatch: requested ${blockNumber.toString()}, got ${header.number.toString()}`,
        );
      }
      cache.set(blockNumber, header);
      while (cache.size > maxEntries) {
        const oldest = cache.keys().next().value;
        if (oldest === undefined) break;
        cache.delete(oldest);
      }
      return header;
    },
    seed(header) {
      cache.delete(header.number);
      cache.set(header.number, header);
      while (cache.size > maxEntries) {
        const oldest = cache.keys().next().value;
        if (oldest === undefined) break;
        cache.delete(oldest);
      }
    },
    clear() {
      cache.clear();
    },
  };
}

/** Error shapes a provider returns when a getLogs range or filter is too large. */
export function isLogRangeError(error: unknown): boolean {
  const message = errorMessageOf(error);
  return /block range|range is too large|query returned more than|response size exceeded|too many results|log response size|max range|exceeded max/i.test(
    message,
  );
}

/** Split a filter's array-valued topic into chunks so a provider topic cap is respected. */
export function shardLogFilter(filter: LogFilter, maxTopicValues: number): LogFilter[] {
  if (maxTopicValues <= 0) throw new Error('maxTopicValues must be positive');
  const topics = filter.topics;
  if (topics === undefined) return [filter];
  const index = topics.findIndex((topic) => Array.isArray(topic) && topic.length > maxTopicValues);
  if (index < 0) return [filter];
  const values = topics[index] as readonly string[];
  const out: LogFilter[] = [];
  for (let start = 0; start < values.length; start += maxTopicValues) {
    const nextTopics = [...topics];
    nextTopics[index] = values.slice(start, start + maxTopicValues);
    out.push({ ...filter, topics: nextTopics });
  }
  return out;
}

export type FetchLogsOptions = {
  maxRangeBlocks: bigint;
  minRangeBlocks?: bigint;
  maxPoolsPerFilter?: number;
  signal?: AbortSignal;
  onChunk?: (info: { fromBlock: bigint; toBlock: bigint; calls: number }) => void;
};

/**
 * Fetch logs over [fromBlock, toBlock] with provider-cost guardrails:
 * topic lists are sharded to the provider cap and the block range shrinks
 * adaptively when a provider rejects a range. The result is sorted and
 * de-duplicated by the raw log key.
 */
export async function fetchLogsAdaptive(
  rpc: Pick<CandleRpc, 'getLogs'>,
  filter: LogFilter,
  fromBlock: bigint,
  toBlock: bigint,
  options: FetchLogsOptions,
): Promise<RawRpcLog[]> {
  if (toBlock < fromBlock) return [];
  const minRange = options.minRangeBlocks ?? 1n;
  const maxRange = options.maxRangeBlocks < minRange ? minRange : options.maxRangeBlocks;
  const maxPools = options.maxPoolsPerFilter ?? 10;
  const filters = shardLogFilter({ ...filter, topics: filter.topics ?? undefined }, maxPools);
  const deduped = new Map<string, RawRpcLog>();
  let calls = 0;

  for (const shard of filters) {
    let cursor = fromBlock;
    let span = maxRange;
    while (cursor <= toBlock) {
      options.signal?.throwIfAborted();
      const end = cursor + span - 1n > toBlock ? toBlock : cursor + span - 1n;
      calls += 1;
      try {
        const logs = await rpc.getLogs(
          { ...shard, fromBlock: cursor, toBlock: end },
          options.signal,
        );
        for (const log of logs) {
          if (log.removed === true) continue;
          const key = `${log.blockNumber.toString()}:${log.logIndex}:${log.blockHash ?? ''}`;
          if (!deduped.has(key)) deduped.set(key, log);
        }
        options.onChunk?.({ fromBlock: cursor, toBlock: end, calls });
        cursor = end + 1n;
        if (span < maxRange) span = span * 2n > maxRange ? maxRange : span * 2n;
      } catch (error) {
        if (options.signal?.aborted) throw error;
        if (!isLogRangeError(error) || span <= minRange) throw error;
        span = span / 2n < minRange ? minRange : span / 2n;
      }
    }
  }

  return [...deduped.values()].sort((a, b) => {
    if (a.blockNumber !== b.blockNumber) return a.blockNumber < b.blockNumber ? -1 : 1;
    return a.logIndex - b.logIndex;
  });
}

export type FinalityProbe = {
  header: BlockHeader | null;
  mode: 'tag' | 'confirmations';
  tagReliable: boolean | null;
  reason: string | null;
};

export type FinalityConfigLike = {
  mode: 'tag' | 'confirmations';
  confirmations: number;
};

function confirmationHeader(
  rpc: Pick<CandleRpc, 'getBlockNumber' | 'getBlockHeader'>,
  confirmations: number,
): Promise<BlockHeader | null> {
  return rpc.getBlockNumber().then((latest) => {
    const target = latest > BigInt(confirmations) ? latest - BigInt(confirmations) : 0n;
    return rpc.getBlockHeader(target);
  });
}

/**
 * Resolve the finalized head. A `finalized` tag is trusted only when it
 * returns a real header strictly behind latest; otherwise fall back to the
 * configured conservative confirmation depth. A failed latest read propagates
 * so the caller never advances finality on an unknown head.
 */
export async function probeFinalizedHead(
  rpc: Pick<CandleRpc, 'getBlockNumber' | 'getBlockHeader'>,
  finality: FinalityConfigLike,
): Promise<FinalityProbe> {
  if (finality.mode === 'confirmations') {
    const header = await confirmationHeader(rpc, finality.confirmations);
    return { header, mode: 'confirmations', tagReliable: null, reason: null };
  }
  const latest = await rpc.getBlockHeader('latest');
  if (latest === null) throw new Error('latest block header is missing');
  try {
    const tagged = await rpc.getBlockHeader('finalized');
    if (tagged === null || !/^0x[0-9a-f]{64}$/.test(tagged.hash)) {
      throw new Error('finalized tag returned no verifiable hash');
    }
    if (tagged.number >= latest.number) {
      throw new Error('finalized tag equals latest');
    }
    return { header: tagged, mode: 'tag', tagReliable: true, reason: null };
  } catch (error) {
    const reason = errorMessageOf(error);
    const fallback = await confirmationHeader(rpc, finality.confirmations);
    return { header: fallback, mode: 'confirmations', tagReliable: false, reason };
  }
}

export type WebSocketLike = {
  onopen: ((event: unknown) => void) | null;
  onmessage: ((event: { data: unknown }) => void) | null;
  onerror: ((event: unknown) => void) | null;
  onclose: ((event: unknown) => void) | null;
  send(data: string): void;
  close(): void;
  readyState?: number;
};

export type WebSocketFactory = (url: string) => WebSocketLike;

export type WsSubscriptionHandle = {
  id: string;
  close(): Promise<void>;
};

export type WsLogClientOptions = {
  url: string;
  timeoutMs?: number;
  WebSocketImpl?: WebSocketFactory;
  onClose?: (reason: string) => void;
};

export type WsLogClient = {
  connect(): Promise<void>;
  subscribeLogs(filter: LogFilter, onLog: (log: RawRpcLog) => void): Promise<WsSubscriptionHandle>;
  close(): Promise<void>;
  isConnected(): boolean;
};

type WsPending = {
  resolve: (value: unknown) => void;
  reject: (error: Error) => void;
  timer: NodeJS.Timeout;
};

type WsNotification = {
  method?: string;
  params?: { subscription?: string; result?: RawLogPayload };
};

function parseSubscribeResult(payload: RawLogPayload): RawRpcLog {
  return parseRawLog(payload);
}

/**
 * Minimal JSON-RPC WebSocket client for `eth_subscribe('logs')`. Reconnect and
 * resubscribe state belong to the caller so a reconnect always reconciles before
 * trusting live logs again.
 */
export function createWsLogClient(options: WsLogClientOptions): WsLogClient {
  const timeoutMs = options.timeoutMs ?? 15_000;
  const WebSocketImpl: WebSocketFactory =
    options.WebSocketImpl ?? ((url) => new WebSocket(url) as unknown as WebSocketLike);
  let socket: WebSocketLike | null = null;
  let connected = false;
  let nextId = 1;
  const pending = new Map<number, WsPending>();
  const subscriptions = new Map<string, (log: RawRpcLog) => void>();
  const closedSubscriptions = new Set<string>();

  const rejectPending = (error: Error): void => {
    for (const [id, entry] of pending) {
      clearTimeout(entry.timer);
      pending.delete(id);
      entry.reject(error);
    }
  };

  const sendRequest = (method: string, params: unknown[]): Promise<unknown> => {
    const current = socket;
    if (current === null || !connected) {
      return Promise.reject(new Error('websocket not connected'));
    }
    const id = nextId++;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        pending.delete(id);
        reject(new Error(`websocket ${method} timed out`));
      }, timeoutMs);
      pending.set(id, { resolve, reject, timer });
      try {
        current.send(JSON.stringify({ jsonrpc: '2.0', id, method, params }));
      } catch (error) {
        clearTimeout(timer);
        pending.delete(id);
        reject(error instanceof Error ? error : new Error(errorMessageOf(error)));
      }
    });
  };

  function handleMessage(payload: unknown): void {
    if (payload === null || typeof payload !== 'object') return;
    const message = payload as JsonRpcResponse & WsNotification;
    if (message.method === 'eth_subscription' && message.params !== undefined) {
      const subId = message.params.subscription;
      const result = message.params.result;
      if (typeof subId !== 'string' || result === undefined) return;
      const handler = subscriptions.get(subId);
      if (handler === undefined) return;
      try {
        handler(parseSubscribeResult(result));
      } catch {
        // Malformed notifications are ignored; the periodic reconcile repairs coverage.
      }
      return;
    }
    const id = message.id;
    if (typeof id !== 'number') return;
    const entry = pending.get(id);
    if (entry === undefined) return;
    pending.delete(id);
    clearTimeout(entry.timer);
    if (message.error !== undefined) {
      const code = message.error.code === undefined ? '' : ` (${String(message.error.code)})`;
      entry.reject(
        new Error(`websocket request failed${code}: ${message.error.message ?? 'unknown error'}`),
      );
    } else {
      entry.resolve(message.result);
    }
  }

  return {
    connect() {
      if (connected) return Promise.resolve();
      const opened = deferred<void>();
      const ws = WebSocketImpl(options.url);
      socket = ws;
      ws.onmessage = (event) => {
        try {
          const data = typeof event.data === 'string' ? event.data : String(event.data);
          handleMessage(JSON.parse(data) as unknown);
        } catch {
          // ignore malformed frames
        }
      };
      ws.onerror = () => {
        // onclose carries the terminal state; an error before open settles the promise.
      };
      ws.onclose = () => {
        if (socket !== ws) return;
        connected = false;
        socket = null;
        const reason = 'websocket closed';
        rejectPending(new Error(reason));
        subscriptions.clear();
        opened.reject(new Error(reason));
        options.onClose?.(reason);
      };
      ws.onopen = () => {
        if (socket !== ws) return;
        connected = true;
        opened.resolve();
      };
      const timer = setTimeout(() => {
        if (!connected) {
          opened.reject(new Error('websocket connect timed out'));
          try {
            ws.close();
          } catch {
            // ignore
          }
        }
      }, timeoutMs);
      return opened.promise.finally(() => clearTimeout(timer));
    },
    async subscribeLogs(filter, onLog) {
      if (!connected) throw new Error('websocket not connected');
      const params: Record<string, unknown> = serializeFilter(filter);
      const result = await sendRequest('eth_subscribe', ['logs', params]);
      if (typeof result !== 'string') throw new Error('eth_subscribe returned a non-string id');
      subscriptions.set(result, onLog);
      return {
        id: result,
        async close() {
          if (closedSubscriptions.has(result)) return;
          closedSubscriptions.add(result);
          subscriptions.delete(result);
          if (connected) {
            await sendRequest('eth_unsubscribe', [result]).catch(() => {});
          }
        },
      };
    },
    async close() {
      connected = false;
      const current = socket;
      socket = null;
      if (current !== null) {
        try {
          current.close();
        } catch {
          // ignore
        }
      }
      rejectPending(new Error('websocket closed'));
      subscriptions.clear();
    },
    isConnected: () => connected,
  };
}
