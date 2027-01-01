import { randomBytes } from 'node:crypto';

/** Unambiguous Crockford Base32 alphabet (excludes I, L, O, U). */
export const REFERRAL_CODE_ALPHABET = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
export const REFERRAL_CODE_LENGTH = 8;
export const REFERRAL_CODE_PATTERN = /^[0-9A-HJKMNP-TV-Z]{8}$/;

/**
 * Generate an 8-character Crockford Base32 code from 5 random bytes (40 bits = 8 x 5-bit chunks,
 * zero modulo bias). Accepts an optional entropy provider for deterministic tests.
 */
export function generateReferralCode(
  entropy: (size: number) => Uint8Array = (size) => randomBytes(size),
): string {
  const bytes = entropy(5);
  if (bytes.length < 5) {
    throw new Error('referral code entropy must supply at least 5 bytes');
  }
  const b0 = bytes[0]!;
  const b1 = bytes[1]!;
  const b2 = bytes[2]!;
  const b3 = bytes[3]!;
  const b4 = bytes[4]!;
  const indices = [
    (b0 >> 3) & 0x1f,
    ((b0 & 0x07) << 2) | ((b1 >> 6) & 0x03),
    (b1 >> 1) & 0x1f,
    ((b1 & 0x01) << 4) | ((b2 >> 4) & 0x0f),
    ((b2 & 0x0f) << 1) | ((b3 >> 7) & 0x01),
    (b3 >> 2) & 0x1f,
    ((b3 & 0x03) << 3) | ((b4 >> 5) & 0x07),
    b4 & 0x1f,
  ];
  let out = '';
  for (const idx of indices) {
    out += REFERRAL_CODE_ALPHABET[idx]!;
  }
  return out;
}

/**
 * Trim, uppercase, and strictly validate a candidate referral short code.
 * Disjoint from 42-char `0x...` EVM addresses.
 */
export function normalizeReferralCode(raw: string | null | undefined): string | null {
  if (typeof raw !== 'string') return null;
  const candidate = raw.trim().toUpperCase();
  if (!REFERRAL_CODE_PATTERN.test(candidate)) return null;
  return candidate;
}
