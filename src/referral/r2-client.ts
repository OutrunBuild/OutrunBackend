import { createHash, createHmac } from 'node:crypto';

export interface R2ClientConfig {
  endpoint: string;
  bucket: string;
  accessKeyId: string;
  secretAccessKey: string;
  region?: string | undefined;
  timeoutMs?: number | undefined;
  retries?: number | undefined;
  fetchImpl?: typeof fetch | undefined;
  now?: (() => Date) | undefined;
}

export interface R2ListedObject {
  key: string;
  size: number;
  lastModified: string;
}

export interface R2ObjectHead {
  exists: boolean;
  contentLength: number | null;
  etag: string | null;
}

export interface R2Client {
  putObject(key: string, body: Uint8Array | string, contentType: string): Promise<void>;
  getObject(key: string): Promise<Uint8Array | null>;
  headObject(key: string): Promise<R2ObjectHead>;
  listObjects(prefix: string): Promise<R2ListedObject[]>;
  deleteObject(key: string): Promise<void>;
}

const DEFAULT_TIMEOUT_MS = 15_000;
const DEFAULT_RETRIES = 2;

function sha256Hex(data: Uint8Array | string): string {
  return createHash('sha256').update(data).digest('hex');
}

function hmacSha256(key: Uint8Array | string, data: string): Buffer {
  return createHmac('sha256', key).update(data, 'utf8').digest();
}

/** RFC 3986 URI encoding required by AWS Signature Version 4. */
export function awsUriEncode(value: string, encodeSlash = true): string {
  let out = '';
  for (const byte of Buffer.from(value, 'utf8')) {
    const ch = String.fromCharCode(byte);
    const unreserved =
      (byte >= 0x41 && byte <= 0x5a) || // A-Z
      (byte >= 0x61 && byte <= 0x7a) || // a-z
      (byte >= 0x30 && byte <= 0x39) || // 0-9
      ch === '-' ||
      ch === '_' ||
      ch === '.' ||
      ch === '~';
    if (unreserved || (!encodeSlash && ch === '/')) {
      out += ch;
    } else {
      out += `%${byte.toString(16).toUpperCase().padStart(2, '0')}`;
    }
  }
  return out;
}

function formatAmzDate(date: Date): { amzDate: string; dateStamp: string } {
  const iso = date.toISOString(); // YYYY-MM-DDTHH:mm:ss.sssZ
  const dateStamp = `${iso.slice(0, 4)}${iso.slice(5, 7)}${iso.slice(8, 10)}`;
  const amzDate = `${dateStamp}T${iso.slice(11, 13)}${iso.slice(14, 16)}${iso.slice(17, 19)}Z`;
  return { amzDate, dateStamp };
}

export interface SigV4SignInput {
  method: string;
  url: URL;
  headers: Record<string, string>;
  payloadHash: string;
  accessKeyId: string;
  secretAccessKey: string;
  region: string;
  service?: string | undefined;
  date: Date;
}

/**
 * Pure AWS Signature Version 4 request signer (exposed for deterministic vector tests).
 */
export function signAwsV4Request(input: SigV4SignInput): Record<string, string> {
  const service = input.service ?? 's3';
  const { amzDate, dateStamp } = formatAmzDate(input.date);

  const normalizedHeaders = new Map<string, string>();
  for (const [k, v] of Object.entries(input.headers)) {
    normalizedHeaders.set(k.toLowerCase(), v.trim().replace(/\s+/g, ' '));
  }
  normalizedHeaders.set('host', input.url.host);
  normalizedHeaders.set('x-amz-date', amzDate);
  normalizedHeaders.set('x-amz-content-sha256', input.payloadHash);

  const sortedHeaderNames = [...normalizedHeaders.keys()].sort();
  const canonicalHeaders = sortedHeaderNames
    .map((name) => `${name}:${normalizedHeaders.get(name)!}\n`)
    .join('');
  const signedHeaders = sortedHeaderNames.join(';');

  const queryPairs: Array<[string, string]> = [];
  for (const [k, v] of input.url.searchParams.entries()) {
    queryPairs.push([awsUriEncode(k, true), awsUriEncode(v, true)]);
  }
  queryPairs.sort((a, b) =>
    a[0] === b[0] ? (a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0) : a[0] < b[0] ? -1 : 1,
  );
  const canonicalQuery = queryPairs.map(([k, v]) => `${k}=${v}`).join('&');

  const canonicalUri = awsUriEncode(decodeURIComponent(input.url.pathname), false) || '/';
  const canonicalRequest = [
    input.method.toUpperCase(),
    canonicalUri,
    canonicalQuery,
    canonicalHeaders,
    signedHeaders,
    input.payloadHash,
  ].join('\n');

  const credentialScope = `${dateStamp}/${input.region}/${service}/aws4_request`;
  const stringToSign = [
    'AWS4-HMAC-SHA256',
    amzDate,
    credentialScope,
    sha256Hex(canonicalRequest),
  ].join('\n');

  const kDate = hmacSha256(`AWS4${input.secretAccessKey}`, dateStamp);
  const kRegion = hmacSha256(kDate, input.region);
  const kService = hmacSha256(kRegion, service);
  const kSigning = hmacSha256(kService, 'aws4_request');
  const signature = hmacSha256(kSigning, stringToSign).toString('hex');

  const out: Record<string, string> = {};
  for (const [name, value] of normalizedHeaders) {
    if (name === 'host') continue;
    out[name] = value;
  }
  out.authorization = `AWS4-HMAC-SHA256 Credential=${input.accessKeyId}/${credentialScope}, SignedHeaders=${signedHeaders}, Signature=${signature}`;
  return out;
}

function decodeXmlEntities(raw: string): string {
  return raw
    .replaceAll('&amp;', '&')
    .replaceAll('&lt;', '<')
    .replaceAll('&gt;', '>')
    .replaceAll('&quot;', '"')
    .replaceAll('&apos;', "'");
}

function readXmlTag(block: string, tag: string): string | null {
  const match = new RegExp(`<${tag}>([\\s\\S]*?)</${tag}>`).exec(block);
  return match?.[1] === undefined ? null : decodeXmlEntities(match[1]);
}

export function parseListObjectsV2Xml(xml: string): {
  objects: R2ListedObject[];
  isTruncated: boolean;
  nextContinuationToken: string | null;
} {
  const objects: R2ListedObject[] = [];
  const blockRe = /<Contents>([\s\S]*?)<\/Contents>/g;
  for (const match of xml.matchAll(blockRe)) {
    const block = match[1]!;
    const key = readXmlTag(block, 'Key');
    const sizeRaw = readXmlTag(block, 'Size');
    const lastModified = readXmlTag(block, 'LastModified') ?? '';
    if (key !== null) {
      objects.push({
        key,
        size: sizeRaw !== null && /^[0-9]+$/.test(sizeRaw) ? Number(sizeRaw) : 0,
        lastModified,
      });
    }
  }
  const isTruncated = readXmlTag(xml, 'IsTruncated') === 'true';
  const nextContinuationToken = readXmlTag(xml, 'NextContinuationToken');
  return { objects, isTruncated, nextContinuationToken };
}

function isRetryableStatus(status: number): boolean {
  return status === 429 || status >= 500;
}

export function createR2Client(config: R2ClientConfig): R2Client {
  const base = config.endpoint.replace(/\/+$/, '');
  const region = config.region ?? 'auto';
  const timeoutMs = config.timeoutMs ?? DEFAULT_TIMEOUT_MS;
  const maxRetries = config.retries ?? DEFAULT_RETRIES;
  const fetchImpl = config.fetchImpl ?? fetch;
  const now = config.now ?? (() => new Date());

  const objectUrl = (key: string): URL => {
    const cleanKey = key.replace(/^\/+/, '');
    const encodedKey = cleanKey
      .split('/')
      .map((segment) => encodeURIComponent(segment))
      .join('/');
    return new URL(`${base}/${encodeURIComponent(config.bucket)}/${encodedKey}`);
  };

  const bucketUrl = (): URL => new URL(`${base}/${encodeURIComponent(config.bucket)}`);

  async function send(
    method: string,
    url: URL,
    options: { body?: Uint8Array; contentType?: string } = {},
  ): Promise<Response> {
    const bodyBytes = options.body;
    const payloadHash = sha256Hex(bodyBytes ?? '');
    let lastError: unknown;
    for (let attempt = 0; attempt <= maxRetries; attempt += 1) {
      const headers: Record<string, string> = {};
      if (bodyBytes !== undefined) {
        // Explicit Content-Length avoids R2 411 MissingContentLength on streamed PUT bodies.
        headers['content-length'] = String(bodyBytes.byteLength);
      }
      if (options.contentType !== undefined) {
        headers['content-type'] = options.contentType;
      }
      const signedHeaders = signAwsV4Request({
        method,
        url,
        headers,
        payloadHash,
        accessKeyId: config.accessKeyId,
        secretAccessKey: config.secretAccessKey,
        region,
        service: 's3',
        date: now(),
      });
      try {
        const init: RequestInit = {
          method,
          headers: signedHeaders,
          signal: AbortSignal.timeout(timeoutMs),
        };
        if (bodyBytes !== undefined) {
          init.body = Buffer.from(bodyBytes);
        }
        const response = await fetchImpl(url, init);
        if (isRetryableStatus(response.status) && attempt < maxRetries) {
          await response.arrayBuffer().catch(() => {});
          continue;
        }
        return response;
      } catch (error) {
        lastError = error;
        if (attempt >= maxRetries) throw error;
      }
    }
    throw lastError instanceof Error ? lastError : new Error('R2 request failed');
  }

  return {
    async putObject(key, body, contentType) {
      const bytes = typeof body === 'string' ? Buffer.from(body, 'utf8') : body;
      const response = await send('PUT', objectUrl(key), { body: bytes, contentType });
      if (!response.ok) {
        const detail = await response.text().catch(() => '');
        throw new Error(
          `R2 PUT ${key} failed with HTTP ${response.status}: ${detail.slice(0, 200)}`,
        );
      }
    },

    async getObject(key) {
      const response = await send('GET', objectUrl(key));
      if (response.status === 404) return null;
      if (!response.ok) {
        throw new Error(`R2 GET ${key} failed with HTTP ${response.status}`);
      }
      return new Uint8Array(await response.arrayBuffer());
    },

    async headObject(key) {
      const response = await send('HEAD', objectUrl(key));
      if (response.status === 404) {
        return { exists: false, contentLength: null, etag: null };
      }
      if (!response.ok) {
        throw new Error(`R2 HEAD ${key} failed with HTTP ${response.status}`);
      }
      const lenRaw = response.headers.get('content-length');
      const contentLength = lenRaw !== null && /^[0-9]+$/.test(lenRaw) ? Number(lenRaw) : null;
      return {
        exists: true,
        contentLength,
        etag: response.headers.get('etag'),
      };
    },

    async listObjects(prefix) {
      const all: R2ListedObject[] = [];
      let continuationToken: string | null = null;
      for (;;) {
        const url = bucketUrl();
        url.searchParams.set('list-type', '2');
        url.searchParams.set('prefix', prefix);
        if (continuationToken !== null) {
          url.searchParams.set('continuation-token', continuationToken);
        }
        const response = await send('GET', url);
        if (!response.ok) {
          throw new Error(`R2 LIST ${prefix} failed with HTTP ${response.status}`);
        }
        const xml = await response.text();
        const page = parseListObjectsV2Xml(xml);
        all.push(...page.objects);
        if (!page.isTruncated || page.nextContinuationToken === null) break;
        continuationToken = page.nextContinuationToken;
      }
      return all;
    },

    async deleteObject(key) {
      const response = await send('DELETE', objectUrl(key));
      if (response.status === 404 || response.status === 204 || response.ok) return;
      throw new Error(`R2 DELETE ${key} failed with HTTP ${response.status}`);
    },
  };
}
