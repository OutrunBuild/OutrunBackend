# ADR 1: Zero-build runtime on Node 26

- Status: accepted
- Date: 2026-12-11

## Context

The service is a long-running backend whose correctness depends on the code,
tests, and specification staying aligned. A build step inserts a generated
artifact between the sources that are reviewed and the code that runs in
production, and adds a rebuild/redeploy cycle to every change. Node 26 executes
TypeScript directly by stripping type annotations, so emitting JavaScript is no
longer required to run the service.

## Decision

Run the TypeScript sources directly on Node `>=26 <27`.

- There is no `build` script and no emitted JavaScript. Local development, the
  worker container entrypoint, and the CLI scripts all invoke `.ts` files.
- Relative imports always carry the `.ts` suffix (`allowImportingTsExtensions`),
  because Node resolves the file on disk at runtime.
- `tsc --noEmit` is the type gate. Node's type stripping removes annotations
  but does not typecheck, so type errors never surface from running the code.
- `erasableSyntaxOnly` keeps the source within syntax Node can strip: no `enum`,
  no `namespace`, no parameter properties, and no other non-erasable construct.
- The Docker image installs production dependencies and copies `src`, `config`,
  `migrations`, and `deploy`; it starts `node deploy/entrypoint.ts` with no
  compilation step.

## Consequences

- The reviewed source and the deployed code are the same bytes; there is no
  build artifact that can drift or be forgotten during a deploy.
- Type checking is a separate command (`pnpm typecheck`) and must run in CI and
  the local gate; a process that starts and serves requests proves nothing about
  its types.
- Some TypeScript conveniences are unavailable by construction. Enums and
  namespaces are replaced with unions and plain objects.
- Every relative import ends in `.ts`, including tests, scripts, and files
  loaded by `vitest`.
