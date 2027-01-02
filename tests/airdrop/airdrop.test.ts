import { describe, expect, it } from 'vitest';

import { loadValidatedSnapshot } from '../../src/airdrop/manifest.ts';
import { createAirdropServer } from '../../src/airdrop/server.ts';
import { useDbSuite } from '../helpers/db-suite.ts';
import {
  API_TOKEN,
  CLAIM_TABLES,
  ETH_CREDIT,
  ETH_DISTRIBUTOR,
  FIXTURE_EVM_0,
  FIXTURE_GLOBAL,
  MERKLE_ROOT,
  createHarness,
} from '../helpers/airdrop-fixtures.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

describe.skipIf(!databaseUrl)('Airdrop API end-to-end', () => {
  const getPool = useDbSuite(CLAIM_TABLES);

  it('validates the shared fixture and serves account state over HTTP', async () => {
    const snapshot = loadValidatedSnapshot(FIXTURE_GLOBAL, 'fixture');
    expect(snapshot.merkleRoot).toBe(MERKLE_ROOT);
    expect(snapshot.allocations).toHaveLength(3);
    expect(snapshot.solanaAllocations).toHaveLength(1);
    expect(() => loadValidatedSnapshot(FIXTURE_GLOBAL, 'production')).toThrow(/simulation/);

    const harness = await createHarness(getPool());
    const server = createAirdropServer({
      service: harness.service,
      config: harness.config,
    });
    const port = await server.start(0, '127.0.0.1');
    try {
      const unauthorized = await fetch(`http://127.0.0.1:${port}/v1/airdrop/config`);
      expect(unauthorized.status).toBe(401);
      expect(unauthorized.headers.get('access-control-allow-origin')).toBeNull();

      const configResponse = await fetch(`http://127.0.0.1:${port}/v1/airdrop/config`, {
        headers: { authorization: `Bearer ${API_TOKEN}` },
      });
      expect(configResponse.status).toBe(200);
      expect(await configResponse.json()).toMatchObject({
        tokenSymbol: 'crUUSD',
        decimals: 18,
        campaignStatus: 'active',
        claimChains: [
          expect.objectContaining({
            chainId: 11155111,
            distributor: ETH_DISTRIBUTOR,
            credit: ETH_CREDIT,
          }),
          expect.objectContaining({ chainId: 84532 }),
        ],
      });

      const accountResponse = await fetch(
        `http://127.0.0.1:${port}/v1/airdrop/accounts/${FIXTURE_EVM_0}`,
        { headers: { authorization: `Bearer ${API_TOKEN}` } },
      );
      expect(accountResponse.status).toBe(200);
      expect(await accountResponse.json()).toMatchObject({
        account: FIXTURE_EVM_0,
        eligible: true,
        claimable: true,
        defaultTargetChainId: 11155111,
      });
    } finally {
      await server.close();
    }
  });
});
