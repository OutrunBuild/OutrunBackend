## What changed

## Verification

- [ ] `pnpm check`
- [ ] `pnpm coverage` (CI enforces the thresholds)
- [ ] Cross-repo ABI changed: backend and `../OutrunDapp` updated in the same change, both contract suites run, `contracts/` updated
- [ ] Migration added: new numbered file only, `tests/migrations.test.ts` updated, worker stopped and database backed up before applying
- [ ] `docs/spec.md` and `AGENTS.md` updated when behavior or rules changed

## Risk and rollback
