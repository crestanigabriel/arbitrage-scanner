-- migrate:up

-- The role Grafana's Timescale datasource logs in as. A dashboard query can be any SQL, so the
-- role can only read the detector's tables:
-- - SELECT only. Timescale passes a hypertable's grants on to its chunks, compressed ones too.
--   A new table Grafana should read needs a GRANT in its own migration.
-- - Read-only transactions by default, and a statement timeout, so that a heavy panel can't
--   hold the database.
--
-- The password is for the local stack only, like the other credentials in docker-compose.yml.
-- A role belongs to the whole server, not to one database, so it is created only if missing.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana') THEN
        CREATE ROLE grafana LOGIN PASSWORD 'grafana';
    END IF;
END
$$;

ALTER ROLE grafana SET default_transaction_read_only = on;
ALTER ROLE grafana SET statement_timeout = '30s';

GRANT USAGE ON SCHEMA public TO grafana;
GRANT SELECT ON opportunities, spread_samples, processing_stats TO grafana;

-- migrate:down
REVOKE SELECT ON opportunities, spread_samples, processing_stats FROM grafana;
REVOKE USAGE ON SCHEMA public FROM grafana;

-- The role stays while another database on the server still grants it something.
DO $$
BEGIN
    DROP ROLE grafana;
EXCEPTION WHEN dependent_objects_still_exist THEN
    RAISE NOTICE 'role grafana is still used by another database: kept';
END
$$;
