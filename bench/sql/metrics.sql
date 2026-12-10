SELECT json_build_object(
  'ts', now(),
  'database', current_database(),
  'db_size_bytes', pg_database_size(current_database()),
  'tables', (
    SELECT json_agg(json_build_object(
      'name', relname,
      'live', n_live_tup,
      'dead', n_dead_tup,
      'last_autovacuum', last_autovacuum,
      'autovacuum_count', autovacuum_count
    ) ORDER BY relname)
    FROM pg_stat_user_tables
    WHERE relname IN ('verse_metrics', 'verse_totals', 'verse_volume_hour', 'hour_bucket_state', 'dirty')
  ),
  'bgwriter', (
    SELECT json_build_object(
      'checkpoints_timed', checkpoints_timed,
      'checkpoints_req', checkpoints_req,
      'buffers_checkpoint', buffers_checkpoint,
      'buffers_clean', buffers_clean,
      'maxwritten_clean', maxwritten_clean
    )
    FROM pg_stat_bgwriter
  ),
  'database_stats', (
    SELECT json_build_object(
      'deadlocks', deadlocks,
      'xact_commit', xact_commit,
      'blks_read', blks_read,
      'blks_hit', blks_hit
    )
    FROM pg_stat_database
    WHERE datname = current_database()
  ),
  'wal', (
    SELECT json_build_object(
      'wal_records', wal_records,
      'wal_bytes', wal_bytes,
      'wal_buffers_full', wal_buffers_full
    )
    FROM pg_stat_wal
  )
);
