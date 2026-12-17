-- Provision the site's read-only role. Run as a role that can create roles.
-- Usage: psql "$DATABASE_URL" -v ro_password='<secret>' -f deploy/readonly-role.sql
\set ON_ERROR_STOP on

-- Create once; an existing role keeps its password. Rotate with ALTER ROLE.
SELECT format('CREATE ROLE outrun_ro LOGIN PASSWORD %L', :'ro_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'outrun_ro')\gexec

SELECT format('GRANT CONNECT ON DATABASE %I TO outrun_ro', current_database())\gexec
GRANT USAGE ON SCHEMA public TO outrun_ro;
GRANT SELECT ON verse_metrics, verse_totals, sync_state, service_heartbeat TO outrun_ro;
