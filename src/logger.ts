// Structured JSON logging: one pino instance for the whole service.
// Usage: logger.info({ chainId, verseId }, 'verse recomputed').
// LOG_LEVEL defaults to info when unset or blank.
import { pino } from 'pino';

const level = process.env.LOG_LEVEL?.trim();
export const logger = pino({ level: level === undefined || level === '' ? 'info' : level });
