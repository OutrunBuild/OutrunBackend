// RPC URLs carry API keys in the path or query, so every logged
// error message passes through redactUrl before it leaves the process.
import { describe, expect, it } from 'vitest';

import { errorMessageOf, redactUrl } from '../src/redact.ts';

describe('redactUrl', () => {
  it('keeps the host and fixed path but redacts key-like path segments', () => {
    expect(
      redactUrl(
        'fetch failed for https://eth-mainnet.g.alchemy.com/v2/0123456789abcdef0123456789abcdef',
      ),
    ).toBe('fetch failed for https://eth-mainnet.g.alchemy.com/v2/<redacted>');
    expect(redactUrl('https://rpc.example.com/graphql')).toBe('https://rpc.example.com/graphql');
  });

  it('redacts every query value and drops credentials', () => {
    expect(redactUrl('boom https://user:s3cret@rpc.example.com/v1?apiKey=topsecret')).toBe(
      'boom https://rpc.example.com/v1?apiKey=<redacted>',
    );
  });

  it('handles several URLs in one viem-style message and leaves plain text alone', () => {
    expect(
      redactUrl(
        'HTTP request failed. URL: https://a.example.com/v2/aaaaaaaaaaaaaaaaaaaa. Details: https://b.example.com/v2/bbbbbbbbbbbbbbbbbbbb',
      ),
    ).toBe(
      'HTTP request failed. URL: https://a.example.com/v2/<redacted>. Details: https://b.example.com/v2/<redacted>',
    );
    expect(redactUrl('connection refused')).toBe('connection refused');
  });

  it('redacts ws and wss endpoints with the same key rules', () => {
    expect(
      redactUrl(
        'connect failed wss://base-sepolia.g.alchemy.com/v2/0123456789abcdef0123456789abcdef',
      ),
    ).toBe('connect failed wss://base-sepolia.g.alchemy.com/v2/<redacted>');
    expect(redactUrl('ws://user:secret@rpc.example.com/ws?token=topsecret')).toBe(
      'ws://rpc.example.com/ws?token=<redacted>',
    );
  });

  it('redacts explicitly registered secret values', () => {
    expect(
      errorMessageOf(new Error('token secret-token-value leaked'), ['secret-token-value']),
    ).toBe('token <redacted> leaked');
  });

  it('redacts an Error message through the logging helper', () => {
    const error = new Error(
      'rpc https://rpc.example.com/v2/0123456789abcdef0123456789abcdef failed',
    );
    expect(errorMessageOf(error)).toBe('rpc https://rpc.example.com/v2/<redacted> failed');
    expect(errorMessageOf('string error https://x.example.com/v1?k=v')).toBe(
      'string error https://x.example.com/v1?k=<redacted>',
    );
  });
});
