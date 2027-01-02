// RPC error details are redacted before logging — a transport error
// surfaces the endpoint URL verbatim, and private RPC URLs carry the API key in
// the path or query string. `redactUrl` keeps the host (useful for diagnosis)
// and replaces credentials, key-like path segments and every query value.
// WebSocket RPC endpoints carry keys the same way, so ws:// and wss:// are
// redacted with the same rules as HTTP(S).
const URL_PATTERN = /(?:https?|wss?):\/\/[^\s"'<>)]+/gi;

/** A path segment that looks like an API key rather than a fixed endpoint. */
function isSecretSegment(segment: string): boolean {
  return segment.length >= 16 && /^[A-Za-z0-9_-]+$/.test(segment);
}

/** Replace every occurrence of known secret values inside a message. */
export function redactSecrets(text: string, secrets: readonly string[]): string {
  let out = text;
  for (const secret of secrets) {
    if (secret.length === 0) continue;
    out = out.split(secret).join('<redacted>');
  }
  return out;
}

/** Replace secret-bearing URLs (and known secret values) inside an arbitrary message. */
export function redactUrl(text: string, secrets: readonly string[] = []): string {
  const redacted = text.replace(URL_PATTERN, (raw) => {
    // Sentence punctuation is not part of the URL; keep it outside the parse.
    const trailing = /[.,;:!?]+$/.exec(raw)?.[0] ?? '';
    const body = trailing.length > 0 ? raw.slice(0, -trailing.length) : raw;
    let url: URL;
    try {
      url = new URL(body);
    } catch {
      return `${'<redacted-url>'}${trailing}`;
    }
    const path = url.pathname
      .split('/')
      .map((segment) => (isSecretSegment(segment) ? '<redacted>' : segment))
      .join('/');
    const query = [...url.searchParams.keys()]
      .map((key) => `${encodeURIComponent(key)}=<redacted>`)
      .join('&');
    return `${url.protocol}//${url.host}${path}${query.length > 0 ? `?${query}` : ''}${trailing}`;
  });
  return secrets.length > 0 ? redactSecrets(redacted, secrets) : redacted;
}

/** Error-to-log-value conversion: the message never carries a raw URL or known secret value. */
export function errorMessageOf(error: unknown, secrets: readonly string[] = []): string {
  return redactUrl(error instanceof Error ? error.message : String(error), secrets);
}

/**
 * True for the abort/timeout DOMException names an AbortSignal deadline raises
 * (`TimeoutError` from AbortSignal.timeout, `AbortError` from a manual abort),
 * so a caller can tell a deadline-interrupted read from a bad payload.
 */
export function isAbortError(cause: unknown): boolean {
  return cause instanceof Error && (cause.name === 'TimeoutError' || cause.name === 'AbortError');
}
