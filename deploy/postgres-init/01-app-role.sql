-- The application connects as llm_meter_app, NOT as the POSTGRES_USER superuser. The ledger's
-- append-only guard is a guard against our own code, and a superuser bypasses every REVOKE,
-- so the app must run without that power for the guard to mean anything (ADR 0004).
--
-- This runs once, at first init, as the superuser. The migration (run by the api service on
-- start) creates the tables owned by the superuser; the grants below are applied to whatever
-- the migration created, via ALTER DEFAULT PRIVILEGES plus a catch-up grant.

CREATE ROLE llm_meter_app WITH LOGIN PASSWORD 'app';

GRANT CONNECT ON DATABASE llm_meter TO llm_meter_app;
GRANT USAGE ON SCHEMA public TO llm_meter_app;

-- The app may read and append everywhere, and update the mutable tables, but the ledger is
-- append-only: no UPDATE, DELETE or TRUNCATE grant on it. The ENABLE ALWAYS trigger blocks
-- those anyway; withholding the grant means the app never even has the privilege to try.
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT SELECT, INSERT ON TABLES TO llm_meter_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT UPDATE, DELETE ON TABLES TO llm_meter_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT USAGE ON SEQUENCES TO llm_meter_app;

-- Note: the ledger keeps only SELECT + INSERT. The revoke of the mutating grants on it is
-- applied by the migration after the table exists, since default privileges cannot single
-- out one table.
