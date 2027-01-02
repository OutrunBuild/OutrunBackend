const MAX_PROPOSAL_TITLE_LENGTH = 100;
const MAX_VERSE_SYMBOL_LENGTH = 32;

// Strip ASCII control chars (excluding \n/\r handled first) plus Unicode zero-width and BiDi overrides.
const CONTROL_AND_BIDI_RE =
  /[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f-\u009f\u200b-\u200f\u202a-\u202e\u2066-\u2069]/g;

// Match any URI scheme (http://, https://, tg://, javascript:, data:, etc.).
const URI_SCHEME_RE = /\b[a-z][a-z0-9+.-]*:\/\/\S+|\b(?:javascript|vbscript|data):\S*/gi;

// Match bare domains and shorteners with or without path (e.g. evil.io, www.evil.com/claim, bit.ly).
const BARE_DOMAIN_RE =
  /\b(?:www\.)?[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*\.(?:[a-z]{2,24})(?:\/\S*)?/gi;

/**
 * Strip URLs, bare domains, Telegram @mentions, markdown syntax, HTML-like tags,
 * control/BiDi characters, and newlines from on-chain user-submitted text before
 * it is interpolated into bot alerts.
 */
export function sanitizeInlineText(raw: string, maxLength: number, fallback: string): string {
  const firstNonEmptyLine =
    raw
      .replace(/\r\n?/g, '\n')
      .replace(CONTROL_AND_BIDI_RE, '')
      .split('\n')
      .map((line) => line.trim())
      .find((line) => line.length > 0) ?? '';
  const cleaned = firstNonEmptyLine
    // Replace markdown links [label](url) with label only.
    .replace(/\[([^\]]*)\]\([^)]*\)/g, '$1')
    // Strip URI schemes and bare domains.
    .replace(URI_SCHEME_RE, '')
    .replace(BARE_DOMAIN_RE, '')
    // Drop every '@' so no Telegram @username mention can render as a clickable link,
    // whatever punctuation precedes it.
    .replace(/@+/g, '')
    // Strip markdown heading/emphasis/code/quote chars and angle brackets.
    .replace(/[#*_`~<>[\]]+/g, ' ')
    // Collapse whitespace.
    .replace(/\s+/g, ' ')
    .trim();
  if (cleaned.length === 0) return fallback;
  if (cleaned.length <= maxLength) return cleaned;
  return `${cleaned.slice(0, maxLength - 3).trimEnd()}...`;
}

export function sanitizeProposalTitle(rawDescription: string): string {
  return sanitizeInlineText(rawDescription, MAX_PROPOSAL_TITLE_LENGTH, '(Untitled proposal)');
}

/**
 * Strictly sanitize on-chain verse symbols using an explicit safe-character allowlist
 * so symbols can never inject domains, paths, schemes, or @mentions into bot messages.
 */
export function sanitizeVerseSymbol(rawSymbol: string, verseId: bigint): string {
  const fallback = `Verse #${verseId.toString()}`;
  const firstNonEmptyLine =
    rawSymbol
      .replace(/\r\n?/g, '\n')
      .replace(CONTROL_AND_BIDI_RE, '')
      .split('\n')
      .map((line) => line.trim())
      .find((line) => line.length > 0) ?? '';
  const stripped = firstNonEmptyLine
    .replace(URI_SCHEME_RE, '')
    .replace(BARE_DOMAIN_RE, '')
    .replace(/[^A-Za-z0-9$_+-]+/g, '')
    .trim();
  if (stripped.length === 0) return fallback;
  if (stripped.length <= MAX_VERSE_SYMBOL_LENGTH) return stripped;
  return `${stripped.slice(0, MAX_VERSE_SYMBOL_LENGTH - 3)}...`;
}
