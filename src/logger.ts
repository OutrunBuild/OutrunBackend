// Structured JSON logging: one pino instance for the whole service.
// Usage: logger.info({ chainId, verseId }, 'verse recomputed').
import { pino } from 'pino';

export const logger = pino({ level: process.env.LOG_LEVEL ?? 'info' });
