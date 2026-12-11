/** Lane cadences: structure 5 min, price 10 min, rollup 1 h, treasury 20 min. */
export const STRUCTURE_LANE_MS = 5 * 60_000;
export const ROLLUP_LANE_MS = 60 * 60_000;
export const TREASURY_LANE_MS = 20 * 60_000;
/** Frequent enough that a 5-minute lane round can never look like a dead worker. */
export const HEARTBEAT_MS = 30_000;
/**
 * How often the lock session is asked for a statement. The session is otherwise
 * idle, so this probe is what turns a connection that died without a FIN into
 * the same lost-lock path a server-side disconnect takes.
 */
export const LOCK_HEARTBEAT_MS = 30_000;
/**
 * Client-side deadline for every statement on the lock session. Without it a
 * probe landing on a half-open connection waits for the kernel's retransmit
 * budget (minutes), so the probe would not bound detection at all; with it, a
 * session that cannot answer is declared lost on the heartbeat's own scale.
 */
export const LOCK_PROBE_TIMEOUT_MS = 30_000;
/** TCP keepalive delay for the lock session: a second, slower line of defence. */
export const LOCK_KEEPALIVE_DELAY_MS = 10_000;
/** Cross-instance mutex: one fixed key for the service. */
export const ADVISORY_LOCK_KEY = 742_119_021;
export const READINESS_RETRY_MS = 5_000;
export const READINESS_RETRY_MAX_MS = 5 * 60_000;
/**
 * dirty(treasury) rows per take. A batch size, not the round's work cap: the
 * drain keeps taking batches until the queue empties or the round's drain
 * budget is spent (rate-limit semantics).
 */
export const TREASURY_DIRTY_BATCH = 500;

/**
 * How long a shutdown waits for the in-flight lane rounds to unwind. Rounds
 * leave at their next checkpoint once stop() aborts, but a call that cannot be
 * interrupted (an RPC read, a long scan) still bounds that by its own timeout;
 * past the grace the process exits the way a crash would and the lanes replay
 * the interrupted work.
 */
export const SHUTDOWN_GRACE_MS = 30_000;

/**
 * EX_CONFIG: a duplicate instance is a deployment/configuration error, not a
 * crash. The supervisor must not auto-restart it; a real crash stays exit 1.
 */
export const WORKER_BUSY_EXIT_CODE = 78;
