export interface RateLimitEntry {
  key: string;
  max: number;
  windowMs?: number | undefined;
}

export interface RateLimitDecision {
  allowed: boolean;
  retryAfterSeconds: number;
}

export interface RateLimitStore {
  hasCapacity(entries: readonly RateLimitEntry[]): Promise<RateLimitDecision>;
  consumeMany(entries: readonly RateLimitEntry[]): Promise<RateLimitDecision>;
  consume(rawKey: string, max: number, windowMs?: number): Promise<RateLimitDecision>;
  reset?(): void;
}

export class RateLimitBackendError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'RateLimitBackendError';
  }
}

export class RateLimiter {
  private readonly buckets = new Map<string, { stamps: number[]; windowMs: number }>();
  private readonly windowMs: number;
  private readonly nowMs: () => number;
  private readonly maxBuckets: number;

  constructor(windowMs: number, nowMs: () => number = () => Date.now(), maxBuckets = 10_000) {
    if (!Number.isFinite(windowMs) || windowMs <= 0) {
      throw new Error('rate limiter windowMs must be a positive number');
    }
    this.windowMs = windowMs;
    this.nowMs = nowMs;
    this.maxBuckets = maxBuckets;
  }

  private keyOf(rawKey: string): string {
    return rawKey.length > 200 ? rawKey.slice(0, 200) : rawKey;
  }

  private windowFor(entry: RateLimitEntry): number {
    const candidate = entry.windowMs;
    if (candidate !== undefined && Number.isFinite(candidate) && candidate > 0) {
      return candidate;
    }
    return this.windowMs;
  }

  private prune(now: number): void {
    for (const [key, bucket] of this.buckets) {
      const last = bucket.stamps[bucket.stamps.length - 1];
      if (last === undefined || last <= now - bucket.windowMs) this.buckets.delete(key);
    }
    while (this.buckets.size >= this.maxBuckets) {
      const oldestKey = this.buckets.keys().next().value as string | undefined;
      if (oldestKey === undefined) break;
      this.buckets.delete(oldestKey);
    }
  }

  hasCapacity(entries: readonly RateLimitEntry[]): RateLimitDecision {
    const now = this.nowMs();
    const grouped = new Map<string, { max: number; count: number; windowMs: number }>();
    for (const entry of entries) {
      const key = this.keyOf(entry.key);
      const windowMs = this.windowFor(entry);
      const current = grouped.get(key);
      if (current === undefined) {
        grouped.set(key, { max: entry.max, count: 1, windowMs });
      } else {
        current.count += 1;
        current.max = Math.min(current.max, entry.max);
        current.windowMs = Math.max(current.windowMs, windowMs);
      }
    }
    for (const [key, { max, count, windowMs }] of grouped) {
      const bucket = this.buckets.get(key);
      const effectiveWindowMs = Math.max(windowMs, bucket?.windowMs ?? 0);
      const cutoff = now - effectiveWindowMs;
      const existing = (bucket?.stamps ?? []).filter((stamp) => stamp > cutoff);
      if (existing.length + count > max) {
        const oldest = existing[0] ?? now;
        const retryAfterSeconds = Math.max(1, Math.ceil((oldest + effectiveWindowMs - now) / 1000));
        return { allowed: false, retryAfterSeconds };
      }
    }
    return { allowed: true, retryAfterSeconds: 0 };
  }

  consumeMany(entries: readonly RateLimitEntry[]): RateLimitDecision {
    const precheck = this.hasCapacity(entries);
    if (!precheck.allowed) return precheck;
    const now = this.nowMs();
    for (const entry of entries) {
      const key = this.keyOf(entry.key);
      const windowMs = this.windowFor(entry);
      if (!this.buckets.has(key) && this.buckets.size >= this.maxBuckets) this.prune(now);
      const bucket = this.buckets.get(key);
      const effectiveWindowMs = Math.max(windowMs, bucket?.windowMs ?? 0);
      const cutoff = now - effectiveWindowMs;
      const existing = (bucket?.stamps ?? []).filter((stamp) => stamp > cutoff);
      existing.push(now);
      this.buckets.set(key, { stamps: existing, windowMs: effectiveWindowMs });
    }
    return { allowed: true, retryAfterSeconds: 0 };
  }

  consume(rawKey: string, max: number, windowMs?: number): RateLimitDecision {
    return this.consumeMany([{ key: rawKey, max, windowMs }]);
  }

  reset(): void {
    this.buckets.clear();
  }
}

export class MemoryRateLimitStore implements RateLimitStore {
  private readonly limiter: RateLimiter;

  constructor(windowMs: number, nowMs?: () => number, maxBuckets?: number) {
    this.limiter = new RateLimiter(windowMs, nowMs, maxBuckets);
  }

  async hasCapacity(entries: readonly RateLimitEntry[]): Promise<RateLimitDecision> {
    return this.limiter.hasCapacity(entries);
  }

  async consumeMany(entries: readonly RateLimitEntry[]): Promise<RateLimitDecision> {
    return this.limiter.consumeMany(entries);
  }

  async consume(rawKey: string, max: number, windowMs?: number): Promise<RateLimitDecision> {
    return this.limiter.consume(rawKey, max, windowMs);
  }

  reset(): void {
    this.limiter.reset();
  }
}

export interface UpstashRedisRateLimitOptions {
  restUrl: string;
  restToken: string;
  windowMs: number;
  keyPrefix?: string | undefined;
  timeoutMs?: number | undefined;
  fetchImpl?: typeof fetch | undefined;
}

// Atomic multi-key fixed-window check/consume Lua script.
// KEYS[1..N]: rate limit keys
// ARGV[1]: '1' to consume, '0' to check capacity only
// ARGV[2..2+3*(i-1)]: for each key: max, increment, windowMs
const ATOMIC_MULTI_RATE_LIMIT_LUA = `
local consume = tonumber(ARGV[1])
local n = #KEYS
for i = 1, n do
  local maxv = tonumber(ARGV[2 + (i - 1) * 3])
  local inc = tonumber(ARGV[3 + (i - 1) * 3])
  local win = tonumber(ARGV[4 + (i - 1) * 3])
  local cur = tonumber(redis.call('GET', KEYS[i]) or '0')
  if cur + inc > maxv then
    local ttl = tonumber(redis.call('PTTL', KEYS[i]))
    if ttl < 1 then ttl = win end
    return {0, math.ceil(ttl / 1000)}
  end
end
if consume == 1 then
  for i = 1, n do
    local inc = tonumber(ARGV[3 + (i - 1) * 3])
    local win = tonumber(ARGV[4 + (i - 1) * 3])
    local nextv = redis.call('INCRBY', KEYS[i], inc)
    if nextv == inc then
      redis.call('PEXPIRE', KEYS[i], win)
    end
  end
end
return {1, 0}
`;

export function createUpstashRedisRateLimitStore(
  options: UpstashRedisRateLimitOptions,
): RateLimitStore {
  const restUrl = options.restUrl.replace(/\/+$/, '');
  const prefix = options.keyPrefix ?? 'outrun:claim:rl:';
  const timeoutMs = options.timeoutMs ?? 2_000;
  const fetchImpl = options.fetchImpl ?? fetch;

  const run = async (
    entries: readonly RateLimitEntry[],
    consume: boolean,
  ): Promise<RateLimitDecision> => {
    if (entries.length === 0) return { allowed: true, retryAfterSeconds: 0 };
    const grouped = new Map<string, { max: number; count: number; windowMs: number }>();
    for (const entry of entries) {
      const normalized = entry.key.length > 200 ? entry.key.slice(0, 200) : entry.key;
      const fullKey = `${prefix}${normalized}`;
      const win =
        entry.windowMs !== undefined && Number.isFinite(entry.windowMs) && entry.windowMs > 0
          ? Math.ceil(entry.windowMs)
          : Math.ceil(options.windowMs);
      const existing = grouped.get(fullKey);
      if (existing === undefined) {
        grouped.set(fullKey, { max: entry.max, count: 1, windowMs: win });
      } else {
        existing.count += 1;
        existing.max = Math.min(existing.max, entry.max);
        existing.windowMs = Math.max(existing.windowMs, win);
      }
    }
    const keys = [...grouped.keys()];
    const command: Array<string | number> = [
      'EVAL',
      ATOMIC_MULTI_RATE_LIMIT_LUA,
      keys.length,
      ...keys,
      consume ? '1' : '0',
    ];
    for (const key of keys) {
      const spec = grouped.get(key)!;
      command.push(String(spec.max), String(spec.count), String(spec.windowMs));
    }
    let response: Response;
    try {
      response = await fetchImpl(restUrl, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${options.restToken}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify(command),
        signal: AbortSignal.timeout(timeoutMs),
      });
    } catch {
      throw new RateLimitBackendError('Redis rate limit store request failed');
    }
    let body: unknown;
    try {
      body = await response.json();
    } catch {
      throw new RateLimitBackendError('Redis rate limit store returned invalid JSON');
    }
    if (!response.ok || body === null || typeof body !== 'object' || 'error' in body) {
      throw new RateLimitBackendError('Redis rate limit store rejected command');
    }
    const result = (body as { result?: unknown }).result;
    if (!Array.isArray(result) || result.length < 2) {
      throw new RateLimitBackendError('Redis rate limit store returned unexpected result');
    }
    const allowed = Number(result[0]) === 1;
    const retryAfter = Number(result[1]);
    return {
      allowed,
      retryAfterSeconds: allowed ? 0 : Math.max(1, Number.isFinite(retryAfter) ? retryAfter : 1),
    };
  };

  return {
    hasCapacity: (entries) => run(entries, false),
    consumeMany: (entries) => run(entries, true),
    consume: (rawKey, max, windowMs) => run([{ key: rawKey, max, windowMs }], true),
  };
}
