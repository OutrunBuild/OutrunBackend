import { encodeAbiParameters, keccak256, type Hex } from 'viem';

const BASE58_ALPHABET = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz';

export function decodeBase58(value: string): Uint8Array {
  if (value.length === 0) throw new Error('empty base58 address');
  let numeric = 0n;
  for (const char of value) {
    const index = BASE58_ALPHABET.indexOf(char);
    if (index < 0) throw new Error('invalid base58 character');
    numeric = numeric * 58n + BigInt(index);
  }
  const bytes: number[] = [];
  let remainder = numeric;
  while (remainder > 0n) {
    bytes.unshift(Number(remainder & 0xffn));
    remainder >>= 8n;
  }
  for (const char of value) {
    if (char !== '1') break;
    bytes.unshift(0);
  }
  return Uint8Array.from(bytes);
}

export function decodeSolanaAddress(value: string): { bytes: Uint8Array; hex: Hex } {
  if (!/^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(value)) {
    throw new Error('not a base58 Solana address');
  }
  const bytes = decodeBase58(value);
  if (bytes.length !== 32) throw new Error('Solana public key must be 32 bytes');
  const hex = `0x${Buffer.from(bytes).toString('hex')}` as Hex;
  return { bytes, hex };
}

export function hashLeaf(account: string, amountWei: bigint): Hex {
  const encoded = encodeAbiParameters(
    [{ type: 'address' }, { type: 'uint256' }],
    [account as Hex, amountWei],
  );
  const inner = keccak256(encoded);
  return keccak256(inner);
}

function hashPair(left: Hex, right: Hex): Hex {
  const a = left.toLowerCase();
  const b = right.toLowerCase();
  return a <= b ? keccak256(`${a}${b.slice(2)}` as Hex) : keccak256(`${b}${a.slice(2)}` as Hex);
}

export function verifyProof(proof: readonly string[], root: Hex, leaf: Hex): boolean {
  let computed = leaf;
  for (const element of proof) {
    if (!/^0x[0-9a-fA-F]{64}$/.test(element)) return false;
    computed = hashPair(computed, element as Hex);
  }
  return computed.toLowerCase() === root.toLowerCase();
}

export function buildMerkleRoot(leaves: readonly Hex[]): Hex {
  if (leaves.length === 0) throw new Error('cannot build Merkle tree with zero leaves');
  let level = [...leaves].map((leaf) => leaf.toLowerCase() as Hex).sort();
  while (level.length > 1) {
    const next: Hex[] = [];
    for (let index = 0; index < level.length; index += 2) {
      const left = level[index]!;
      const right = level[index + 1];
      next.push(right === undefined ? left : hashPair(left, right));
    }
    level = next;
  }
  return level[0]!;
}

export function voucherIdFor(poolId: bigint, solanaPubkeyHex: Hex): Hex {
  const encoded = encodeAbiParameters(
    [{ type: 'uint256' }, { type: 'bytes32' }],
    [poolId, solanaPubkeyHex],
  );
  return keccak256(encoded);
}

export function decimalUsdToWei(value: unknown): bigint {
  const text =
    typeof value === 'number'
      ? String(value)
      : typeof value === 'string'
        ? value.trim()
        : typeof value === 'bigint'
          ? value.toString()
          : '';
  if (!/^\d+(\.\d+)?$/.test(text)) throw new Error('amountUsd must be a non-negative decimal');
  const [whole, fraction = ''] = text.split('.');
  if (fraction.length > 18) throw new Error('amountUsd has more than 18 decimals');
  const fractional = BigInt((fraction + '0'.repeat(18)).slice(0, 18) || '0');
  return BigInt(whole!) * 10n ** 18n + fractional;
}

export function parseWei(value: unknown): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value) || value < 0) throw new Error('amountWei must be an integer');
    return BigInt(value);
  }
  if (typeof value === 'string' && /^[0-9]{1,78}$/.test(value)) return BigInt(value);
  throw new Error('amountWei must be a decimal string');
}
