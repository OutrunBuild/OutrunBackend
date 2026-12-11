import type { VerseRow } from '../../ingest/graph.ts';
import { errorMessageOf } from '../../redact.ts';

export function errorMessage(error: unknown): string {
  return errorMessageOf(error);
}

export function byVerseId(a: VerseRow, b: VerseRow): number {
  return a.verseId < b.verseId ? -1 : a.verseId > b.verseId ? 1 : 0;
}
