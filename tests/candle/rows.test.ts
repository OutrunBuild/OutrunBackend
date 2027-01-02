import { describe, expect, it } from 'vitest';

import { rollupHourCandles, upsertMinuteCandles } from '../../src/candles/rows.ts';
import type { CandleBucketRow } from '../../src/candles/types.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

describe.skipIf(!databaseUrl)('candle row store', () => {
  const getPool = useDbSuite(['verse_candle_1m', 'verse_candle_1h']);

  it('bills pacer by actual writes and aborts mid-batch', async () => {
    const pool = getPool();
    const statements: string[] = [];
    const client = await pool.connect();
    const wrapped = Object.create(client);
    wrapped.query = (sql: string, params?: unknown[]) => {
      statements.push(sql);
      return client.query(sql, params);
    };
    wrapped.release = (err?: Error | boolean) => client.release(err);
    const spyPool = wrapped as unknown as Parameters<typeof upsertMinuteCandles>[0];

    const bucket: CandleBucketRow = {
      chainId: 84532,
      verseId: 7n,
      bucketStart: 7200n,
      openPrice: 1,
      highPrice: 2,
      lowPrice: 1,
      closePrice: 2,
      volumeUAsset: 50n,
      uAssetDecimals: 18,
      swapCount: 1,
      firstSwapKey: 1n,
      lastSwapKey: 1n,
    };
    const paceCounts: number[] = [];
    const written = await upsertMinuteCandles(spyPool, [bucket], {
      async pace(rows) {
        paceCounts.push(rows);
      },
    });
    expect(written).toBe(1);
    expect(paceCounts).toEqual([1]);
    expect(statements.some((sql) => sql.includes('INSERT INTO verse_candle_1m'))).toBe(true);

    const controller = new AbortController();
    await expect(
      upsertMinuteCandles(
        spyPool,
        [{ ...bucket, closePrice: 3 }],
        {
          async pace(_rows, signal) {
            controller.abort(new Error('stop'));
            signal?.throwIfAborted();
          },
        },
        controller.signal,
      ),
    ).rejects.toThrow('stop');
    client.release();
  });

  it('rolls up complete minutes and prunes orphan hour rows', async () => {
    const pool = getPool();
    await pool.query('TRUNCATE verse_candle_1m, verse_candle_1h');
    await pool.query(
      `INSERT INTO verse_candle_1h (
         chain_id, verse_id, bucket_start,
         open_price, high_price, low_price, close_price,
         volume_uasset, uasset_decimals, swap_count, first_swap_key, last_swap_key
       ) VALUES (84532, 7, TIMESTAMPTZ 'epoch' + 7200 * INTERVAL '1 second', 1, 1, 1, 1, 100, 18, 1, 1, 1)`,
    );
    const paceCounts: number[] = [];
    const pacer = {
      async pace(rows: number) {
        paceCounts.push(rows);
      },
    };
    const directRolled = await rollupHourCandles(
      pool,
      [{ chainId: 84532, verseId: '7', hourStart: 7200n }],
      pacer,
    );
    expect(directRolled).toBe(0);
    expect(paceCounts).toEqual([1]);
    expect((await pool.query('SELECT 1 FROM verse_candle_1h')).rowCount).toBe(0);

    await pool.query(
      `INSERT INTO verse_candle_1m (
         chain_id, verse_id, bucket_start,
         open_price, high_price, low_price, close_price,
         volume_uasset, uasset_decimals, swap_count, first_swap_key, last_swap_key
       ) VALUES (84532, 7, TIMESTAMPTZ 'epoch' + 7200 * INTERVAL '1 second', 1, 2, 1, 2, 50, 18, 1, 10, 10)`,
    );
    await pool.query(
      `INSERT INTO verse_candle_1h (
         chain_id, verse_id, bucket_start,
         open_price, high_price, low_price, close_price,
         volume_uasset, uasset_decimals, swap_count, first_swap_key, last_swap_key
       ) VALUES (84532, 7, TIMESTAMPTZ 'epoch' + 10800 * INTERVAL '1 second', 1, 1, 1, 1, 100, 18, 1, 1, 1)`,
    );
    paceCounts.length = 0;
    const mixedRolled = await rollupHourCandles(
      pool,
      [
        { chainId: 84532, verseId: '7', hourStart: 7200n },
        { chainId: 84532, verseId: '7', hourStart: 10800n },
      ],
      pacer,
    );
    expect(mixedRolled).toBe(1);
    expect(paceCounts).toEqual([2]);
    const remainingHours = await pool.query<{ bucket_sec: string }>(
      'SELECT EXTRACT(EPOCH FROM bucket_start)::bigint::text AS bucket_sec FROM verse_candle_1h ORDER BY bucket_start',
    );
    expect(remainingHours.rows.map((row) => row.bucket_sec)).toEqual(['7200']);
  });
});
