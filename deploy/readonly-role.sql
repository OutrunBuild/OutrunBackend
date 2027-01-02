-- Provision the site's read-only role. Run as a role that can create roles.
-- Usage: psql "$DATABASE_URL" -v ro_password='<secret>' -f deploy/readonly-role.sql
\set ON_ERROR_STOP on
\if :{?ro_password}
\else
  \echo 'ro_password psql variable is required'
  \quit 3
\endif
SELECT (:'ro_password' = '') AS ro_password_empty \gset
\if :ro_password_empty
  \echo 'ro_password must not be empty'
  \quit 3
\endif

-- Create once; an existing role keeps its password. Rotate with ALTER ROLE.
SELECT format('CREATE ROLE outrun_ro LOGIN PASSWORD %L', :'ro_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'outrun_ro')\gexec

SELECT format('GRANT CONNECT ON DATABASE %I TO outrun_ro', current_database())\gexec
GRANT USAGE ON SCHEMA public TO outrun_ro;
GRANT SELECT ON
  verse_metrics,
  verse_totals,
  sync_state,
  service_heartbeat,
  verse_candle_1m,
  verse_candle_1h,
  candle_sync_state
TO outrun_ro;
ALTER ROLE outrun_ro SET default_transaction_read_only = on;
