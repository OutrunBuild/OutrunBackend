-- Least-privilege PostgreSQL role for the independent Signer Service.
-- The role is created NOLOGIN. After running this script, an operator must set
-- its password from the secret manager and enable LOGIN separately:
--   ALTER ROLE outrun_signer_ro LOGIN PASSWORD '<from secret manager>';
--
-- This role can ONLY read the 8 Season 1 claim tables required by Signer Service
-- to revalidate snapshot integrity, eligibility, chain lock/lease, Solana binding,
-- and existing claim records. Every write or access to non-claim tables is denied.
\set ON_ERROR_STOP on

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'outrun_signer_ro') THEN
    CREATE ROLE outrun_signer_ro NOLOGIN CONNECTION LIMIT 4;
  END IF;
END
$$;

ALTER ROLE outrun_signer_ro SET default_transaction_read_only = on;
ALTER ROLE outrun_signer_ro SET statement_timeout = '5s';
ALTER ROLE outrun_signer_ro SET lock_timeout = '2s';

SELECT format('REVOKE ALL ON DATABASE %I FROM outrun_signer_ro', current_database())\gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO outrun_signer_ro', current_database())\gexec

REVOKE ALL ON SCHEMA public FROM outrun_signer_ro;
GRANT USAGE ON SCHEMA public TO outrun_signer_ro;

REVOKE ALL ON ALL TABLES IN SCHEMA public FROM outrun_signer_ro;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM outrun_signer_ro;

GRANT SELECT ON TABLE
  public.airdrop_snapshot,
  public.airdrop_evm_allocation,
  public.airdrop_solana_allocation,
  public.airdrop_chain_lock,
  public.airdrop_chain_lease,
  public.solana_binding,
  public.airdrop_record,
  public.voucher_record
TO outrun_signer_ro;
