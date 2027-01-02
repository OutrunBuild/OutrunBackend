# Season 1 testnet-v1 claim fixture

仅用于 `Memeverse`、`OutrunBackend`、`OutrunDapp` 的测试网联调和自动化测试，不代表真实名单或批准发放。

生成命令：

```bash
/tmp/airdrop-s1-venv/bin/python scripts/airdrop-s1/build_test_fixture.py
```

固定产物：

- 目录根：`tests/fixtures/claim-testnet-v1/global/`
- 规范入口：`global/merkle/claim_manifest.json`
- EVM Merkle Root：`0x5f4e1b1fea0e5e563426520a302a748ad6e2b3997a6581996fae7f53c6535922`
- EVM 人数 / 总额：3 / `160000000000000000000`
- Solana 人数 / 总额：1 / `25000000000000000000`
- `claim_manifest.json` SHA-256：`29cb85507954200568ea39c641c29accb968dbc820a73f8d70ece3b5059b4b54`

测试网配置：

| 项目 | 值 |
| --- | --- |
| Ethereum Sepolia Merkle `cap` | `160000000000000000000` |
| Base Sepolia Merkle `cap` | `160000000000000000000` |
| Ethereum Sepolia `mintCap` | `185000000000000000000` |
| Base Sepolia `mintCap` | `160000000000000000000` |
| Solana VoucherPool `cap` | `25000000000000000000` |
| Solana VoucherPool `maxClaimAmount` | `300000000000000000000` |

EVM 测试地址：

- `0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266`，`10 crUUSD`，`primaryChain=ethereum`
- `0x70997970c51812dc3a010c7d01b50e0d17dc79c8`，`50 crUUSD`，`primaryChain=bsc`，用于验证测试网 `bsc` 映射不可用时回落到 enabled 链
- `0x3c44cdddb6a900fa2b585dd299e03d12fa4293bc`，`100 crUUSD`，`primaryChain=base`

Solana 测试地址：`FAe4sisG95oZ42w7buUn5qEE4TAnfTTFPiguZUHmhiF`，`25 crUUSD`，验证 `claimChain=ethereum` 在测试网解析为 `11155111`。其 fixture-only Ed25519 seed 为 `000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f`，只能用于本地签名测试。

Backend 常规生产导入必须拒绝此 fixture，因为 `summary.json` 的 `simulation=true` 且没有 `review.json`。测试必须通过独立的 fixture seed 路径导入。
