import { encodeAbiParameters, type Address } from 'viem';
import { describe, expect, it } from 'vitest';

import { decodeMemeverseReturn } from '../../src/candles/abi.ts';
import {
  DECIMALS_SELECTOR,
  GET_MEMEVERSE_BY_VERSE_ID_SELECTOR,
  GET_VERSE_ID_BY_MEMECOIN_SELECTOR,
  encodeDecimalsCall,
  encodeGetMemeverseCall,
  encodeGetVerseIdCall,
} from '../../src/candles/abi.ts';

const U_ASSET = '0xf772439787041648c5c107033da8b3a32ebb3f09' as Address;
const MEMECOIN = '0x60730bde7e8f3247156671bd8223e81c3c128251' as Address;

describe('candle ABI', () => {
  it('decodes getMemeverseByVerseId dynamic tuple return with outer tuple offset', () => {
    const raw = encodeAbiParameters(
      [
        {
          type: 'tuple',
          components: [
            { name: 'name', type: 'string' },
            { name: 'symbol', type: 'string' },
            { name: 'uri', type: 'string' },
            { name: 'desc', type: 'string' },
            { name: 'uAsset', type: 'address' },
            { name: 'currentStage', type: 'uint8' },
            { name: 'flashGenesis', type: 'bool' },
            { name: 'memecoin', type: 'address' },
          ],
        },
      ],
      [
        {
          name: 'Kline Pulse',
          symbol: 'KLINE',
          uri: 'ipfs://kline-pulse-test',
          desc: 'Testnet memecoin',
          uAsset: U_ASSET,
          currentStage: 2,
          flashGenesis: true,
          memecoin: MEMECOIN,
        },
      ],
    );
    expect(decodeMemeverseReturn(raw)).toEqual({
      uAsset: U_ASSET.toLowerCase(),
      memecoin: MEMECOIN.toLowerCase(),
    });
  });

  it('encodes 4-byte function selectors for Launcher and ERC20 calls', () => {
    expect(GET_VERSE_ID_BY_MEMECOIN_SELECTOR).toBe('0x31d65c27');
    expect(GET_MEMEVERSE_BY_VERSE_ID_SELECTOR).toBe('0x1e4a8001');
    expect(DECIMALS_SELECTOR).toBe('0x313ce567');
    expect(encodeGetVerseIdCall(U_ASSET)).toBe(
      `0x31d65c27${U_ASSET.slice(2).toLowerCase().padStart(64, '0')}`,
    );
    expect(encodeGetMemeverseCall(42n)).toBe(`0x1e4a8001${42n.toString(16).padStart(64, '0')}`);
    expect(encodeDecimalsCall()).toBe('0x313ce567');
  });

  it('rejects malformed tuple offsets', () => {
    expect(() => decodeMemeverseReturn('0x')).toThrow(/too short/);
    expect(() => decodeMemeverseReturn(`0x${'00'.repeat(64 * 10)}`)).toThrow(/offset/);
  });
});
