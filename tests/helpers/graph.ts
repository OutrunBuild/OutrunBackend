/** The fields every fake Verse row carries: the reader's keyset ordering key. */
export type GraphVerse = {
  id: string;
  lastActivityAt: string;
  [key: string]: unknown;
};

/** The total order the endpoint promises: (lastActivityAt asc, id asc). */
export function byKeyset(a: GraphVerse, b: GraphVerse): number {
  const tsA = BigInt(a.lastActivityAt);
  const tsB = BigInt(b.lastActivityAt);
  if (tsA !== tsB) return tsA < tsB ? -1 : 1;
  return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
}

/** Faithful graph-node semantics for the reader's start/tie/after documents. */
export function keysetPage(
  dataset: readonly GraphVerse[],
  variables: Record<string, unknown>,
): GraphVerse[] {
  const first = Number(variables.first);
  if (variables.afterTs !== undefined) {
    const afterTs = BigInt(String(variables.afterTs));
    return dataset
      .filter((row) => BigInt(row.lastActivityAt) > afterTs)
      .sort(byKeyset)
      .slice(0, first);
  }
  if (variables.ts !== undefined) {
    const ts = BigInt(String(variables.ts));
    const afterId = String(variables.afterId ?? '');
    return dataset
      .filter((row) => BigInt(row.lastActivityAt) === ts && row.id > afterId)
      .sort(byKeyset)
      .slice(0, first);
  }
  const since = BigInt(String(variables.since));
  const afterId = String(variables.afterId ?? '');
  return dataset
    .filter((row) => BigInt(row.lastActivityAt) >= since && row.id > afterId)
    .sort(byKeyset)
    .slice(0, first);
}

/**
 * Answer only what the document asked for, as a real GraphQL server does. The
 * verses block of every reader document is a flat field list, so its identifiers
 * are exactly the fields a row may carry: a fixture key no document requests is
 * dropped, and a decoder that still reads it fails the way it would in production
 * (BigInt and list fields throw inside the reader; plain fields come back undefined).
 */
export function pickRequested<T extends GraphVerse>(query: string, row: T): Partial<T> {
  const block = /verses\([^)]*\)\s*\{([^}]*)\}/.exec(query);
  if (block === null) throw new Error('fake graph: the document selects no verses { ... } block');
  const requested = new Set(block[1]!.trim().split(/\s+/));
  return Object.fromEntries(
    Object.entries(row).filter(([key]) => requested.has(key)),
  ) as Partial<T>;
}
